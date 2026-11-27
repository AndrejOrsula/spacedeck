//! Browser tests for held plans, their revocation and watch cleanup.

use super::RecordingOps;
use crate::execute::BrowserAnswer;
use crate::executor::EffectExecutor;
use crate::plans::PendingPlan;
use crate::requests::{RequestKindInfo, RequestSlot, SelectionSnapshot};
use crate::{TOKEN_KEY, absorb, requests};
use futures::channel::oneshot;
use ratzilla::ratatui::Terminal;
use ratzilla::ratatui::backend::TestBackend;
use ratzilla::ratatui::buffer::Cell;
use spacedeck_tui::adapter::Freshness;
use spacedeck_tui::app::{ConfirmationMeta, Face, Overlay, RequestKind};
use spacedeck_tui::ops::{
    CancelRequest, GangWatchSnapshot, Gated, OpsError, Plan, PlanRow, ResumeAnswer,
    ResumeLivenessError, ResumePreview, ResumeRequest, RunAnswer, SubmitAnswer, SubmitRequest,
    SyncRequest, SyncRow, SyncWatchSpec, WakeRequest, WatchControlId, WatchControlRequest,
    WatchLifecycle, WatchPolicy, WatchSpec, WatchStartAnswer, WatchStartRequest,
};
use spacedeck_tui::{App, Effect, FleetOps, Key, RequestAccess, View, adapter, app, ops, view};
use std::cell::RefCell;
use std::rc::Rc;
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_futures::js_sys::Promise;
use wasm_bindgen_test::wasm_bindgen_test;

fn planned_wake_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Config;
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    {
        let mut app = app.borrow_mut();
        app.show_confirmation(
            "wake 1 host(s): refused".to_owned(),
            Effect::Wake {
                host: "refused".to_owned(),
            },
            Some("wake-plan".to_owned()),
            Some(u64::MAX),
            Some("wake".to_owned()),
        );
    }
    let selection = SelectionSnapshot::from_app(&app.borrow());
    let mut request = WakeRequest::new("refused");
    request.plan_token = Some("wake-plan".to_owned());
    runtime.pending.borrow_mut().wake = Some(PendingPlan::Wake {
        request,
        selection,
        expires_at: u64::MAX,
    });
    (app, runtime)
}

fn planned_resume_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Jobs;
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    (app, runtime)
}

#[wasm_bindgen_test]
async fn browser_resume_preserves_narrowing_through_plan_and_approval() {
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = planned_resume_runtime(&source);
    runtime.dispatch(Effect::Resume {
        manifest: "sweep".to_owned(),
        run_id: None,
        on: Some("@work".to_owned()),
    });
    super::settle().await;

    {
        let requests = source.resumes.borrow();
        let [request] = requests.as_slice() else {
            panic!("expected 1 resume request, got {}", requests.len());
        };
        assert_eq!(request.on, Some("@work".to_owned()));
        assert_eq!(request.run_id, None);
        assert!(request.plan_only);
        assert!(request.plan_token.is_none());
    }
    let then = match &app.borrow().overlay {
        Overlay::Confirm { then, plan } => {
            assert!(plan.contains("process_group_liveness_unknown"), "{plan}");
            then.clone()
        }
        overlay => panic!("resume plan did not ask for confirmation: {overlay:?}"),
    };
    assert_eq!(
        *then,
        Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some("a".repeat(64)),
            on: Some("@work".to_owned()),
        }
    );

    runtime.key(Key::Char('y'));
    super::settle().await;
    let requests = source.resumes.borrow();
    let [_, second] = requests.as_slice() else {
        panic!("expected 2 resume requests, got {}", requests.len());
    };
    assert_eq!(second.on, Some("@work".to_owned()));
    assert_eq!(second.run_id.as_deref(), Some("a".repeat(64).as_str()));
    assert!(!second.plan_only);
    assert_eq!(second.plan_token.as_deref(), Some("resume-plan"));
    assert!(app.borrow().pending_plan.is_none());
}

#[wasm_bindgen_test]
async fn browser_resume_cannot_spend_a_plan_after_run_selection_changes() {
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = planned_resume_runtime(&source);
    runtime.dispatch(Effect::Resume {
        manifest: "sweep".to_owned(),
        run_id: None,
        on: None,
    });
    super::settle().await;

    runtime.dispatch(Effect::Resume {
        manifest: "sweep".to_owned(),
        run_id: Some("b".repeat(64)),
        on: None,
    });
    super::settle().await;

    assert_eq!(source.resumes.borrow().len(), 1, "stale plan was not sent");
    assert!(runtime.pending.borrow().resume.is_none());
    assert!(app.borrow().pending_plan.is_none());
    assert!(
        app.borrow().status.contains("fresh plan"),
        "{}",
        app.borrow().status
    );
}

#[wasm_bindgen_test]
async fn browser_submit_preview_escape_revokes_once() {
    let (source, _) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.overlay = Overlay::Submit;
    initial.manifests = vec!["job.toml".to_owned()];
    initial.show_submit_plan(
        vec!["preview".to_owned()],
        Some("submit-plan".to_owned()),
        Some(u64::MAX),
    );
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    runtime.key(Key::Esc);
    super::settle().await;
    assert_eq!(*source.revoked.borrow(), vec!["submit-plan"]);
    assert!(app.borrow().submit_plan_token.is_none());
}

/// Every modal key the browser treats as discarding a held submit plan
/// revokes it, including the ones the shared app has no revoke of its own
/// for: a fresh preview, the manifest editor and an unbound key.
#[wasm_bindgen_test]
async fn browser_submit_preview_discarded_by_any_key_revokes_once() {
    for key in [Key::Char('p'), Key::Char('e'), Key::Char('z')] {
        let (source, _) = RecordingOps::new(None);
        let mut initial = App::new(Vec::new());
        initial.face = Face::Browser;
        initial.overlay = Overlay::Submit;
        initial.manifests = vec!["job.toml".to_owned()];
        initial.show_submit_plan(
            vec!["preview".to_owned()],
            Some("submit-plan".to_owned()),
            Some(u64::MAX),
        );
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        runtime.key(key);
        super::settle().await;
        assert_eq!(*source.revoked.borrow(), vec!["submit-plan"], "{key:?}");
    }
}

#[wasm_bindgen_test]
fn browser_refuses_resume_plan_without_a_resolved_run_id() {
    let mut app = App::new(Vec::new());
    app.face = Face::Browser;
    let request = ResumeRequest::new("sweep");
    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::Resume {
            result: Ok(Gated::Plan(Plan {
                token: "unresolved-plan".to_owned(),
                expires_at: u64::MAX,
                action: "resume".to_owned(),
                summary: "resume sweep".to_owned(),
                hosts: vec!["work-1".to_owned()],
                next_step: "press y".to_owned(),
                jobs: None,
                run_id: None,
                request,
            })),
        },
    );

    assert_eq!(app.overlay, Overlay::None);
    assert!(
        app.status.contains("did not resolve a coordinated run id"),
        "{}",
        app.status
    );
}

#[wasm_bindgen_test]
fn browser_resume_result_status_includes_liveness_diagnostic() {
    let mut app = App::new(Vec::new());
    app.face = Face::Browser;
    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::Resume {
            result: Ok(Gated::Completed(ResumeAnswer::Preview(ResumePreview {
                schema: "spacedeck/v1".to_owned(),
                ok: true,
                manifest_id: "sweep".to_owned(),
                run_id: Some("a".repeat(64)),
                found_on: "work-1".to_owned(),
                total: 1,
                already_placed: 1,
                remaining: 0,
                placed_now: 0,
                unread_excluded: Vec::new(),
                liveness_errors: vec![ResumeLivenessError {
                    host: "work-1".to_owned(),
                    job_id: "sd-01JQZ000000000000000000000".to_owned(),
                    liveness_error: "process_group_liveness_unknown".to_owned(),
                }],
            }))),
        },
    );
    assert!(app.status.contains("work-1"), "{}", app.status);
    assert!(app.status.contains(&"a".repeat(64)), "{}", app.status);
    assert!(
        app.status.contains("process_group_liveness_unknown"),
        "{}",
        app.status
    );
}

#[wasm_bindgen_test]
async fn cancelling_a_resume_confirmation_does_not_execute_again() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = planned_resume_runtime(&source);
    runtime.dispatch(Effect::Resume {
        manifest: "sweep".to_owned(),
        run_id: None,
        on: Some("@work".to_owned()),
    });
    super::settle().await;
    runtime.key(Key::Esc);
    super::settle().await;

    assert_eq!(source.resumes.borrow().len(), 1);
    assert_eq!(revoked.borrow().as_slice(), ["resume-plan"]);
    assert!(runtime.pending.borrow().resume.is_none());
    assert_eq!(app.borrow().overlay, Overlay::None);
}

/// A served drain's warnings ride on the answer note; a lost job whose
/// leases stay held must still be named on the status line. The browser
/// prints the terminal's sentence (`spacedeck_tui::adapter`, §3.1), which
/// carries the whole note.
#[wasm_bindgen_test]
fn submit_and_resume_messages_keep_the_drain_warnings_a_note_carries() {
    let warned = "watch the Jobs tab; warning: could not reclaim the leases of lost \
                  job sd-1 on edge: refused; warning: 2 more not shown";
    let submitted = |note: &str| {
        SubmitAnswer::Placed(
            serde_json::from_value(serde_json::json!({
                "schema": "spacedeck.submit.v1", "ok": true, "manifest_id": "seed",
                "run_id": null, "total": 1, "finished": [], "running": [],
                "unplaced": [], "note": note,
            }))
            .unwrap(),
        )
    };
    assert_eq!(
        adapter::submit_status(&submitted(warned)),
        "submit seed: 1 job(s), 0 running, 0 unplaced — watch the Jobs tab; warning: \
         could not reclaim the leases of lost job sd-1 on edge: refused; warning: 2 more \
         not shown"
    );
    assert_eq!(
        adapter::submit_status(&submitted("watch the Jobs tab")),
        "submit seed: 1 job(s), 0 running, 0 unplaced — watch the Jobs tab"
    );
    let resumed = ops::ResumeAnswer::Placed(
        serde_json::from_value(serde_json::json!({
            "schema": "spacedeck.resume.v1", "ok": true, "manifest_id": "seed",
            "run_id": null, "found_on": "edge", "total": 2, "already_placed": 1,
            "remaining": 0, "running": [], "unplaced": [], "note": warned,
        }))
        .unwrap(),
    );
    assert_eq!(
        adapter::resume_status(&resumed),
        "resume seed: 0 remaining, 0 running, 0 unplaced — watch the Jobs tab; warning: \
         could not reclaim the leases of lost job sd-1 on edge: refused; warning: 2 more \
         not shown"
    );
}

/// An approved resume that fails leaves its approval unspent, so the plan
/// is revoked once; one that completes spent it, so nothing is revoked.
#[wasm_bindgen_test]
async fn an_approved_resume_revokes_its_plan_only_when_it_fails() {
    for fails in [true, false] {
        let (source, revoked) = RecordingOps::new(None);
        source.resume_fails.set(fails);
        let (_, runtime) = planned_resume_runtime(&source);
        runtime.dispatch(Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: Some("@work".to_owned()),
        });
        super::settle().await;
        runtime.key(Key::Char('y'));
        super::settle().await;

        assert_eq!(source.resumes.borrow().len(), 2);
        let expected: &[&str] = if fails { &["resume-plan"] } else { &[] };
        assert_eq!(revoked.borrow().as_slice(), expected, "fails={fails}");
    }
}

#[wasm_bindgen_test]
async fn cancelling_a_wake_confirmation_revokes_its_server_plan() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = planned_wake_runtime(&source);

    runtime.key(Key::Esc);
    assert!(runtime.pending.borrow().wake.is_none());
    super::settle().await;

    assert_eq!(revoked.borrow().as_slice(), ["wake-plan"]);
    assert!(source.canned.wakes.lock().unwrap().is_empty());
    assert!(app.borrow().failure.is_none(), "{}", app.borrow().status);
    assert_eq!(app.borrow().status, "revoked wake-plan");
}

#[wasm_bindgen_test]
async fn revocations_have_an_independent_slot_and_drain_in_order() {
    let (source, revoked) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    "private action input".clone_into(&mut initial.submit_text);
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = source;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));

    assert_eq!(
        requests::request_kind(&Effect::RevokePlan {
            token: "one".into()
        }),
        RequestKindInfo {
            slot: RequestSlot::RevokePlan,
            access: RequestAccess::ReadOnly,
        }
    );
    runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
        .expect("in-flight Action mutation");
    assert!(
        runtime
            .book
            .borrow()
            .active
            .contains_key(&RequestSlot::Action)
    );

    runtime.dispatch(Effect::RevokePlan {
        token: "one".into(),
    });
    runtime.dispatch(Effect::RevokePlan {
        token: "two".into(),
    });
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["one", "two"]);
    assert!(
        runtime
            .book
            .borrow()
            .active
            .contains_key(&RequestSlot::Action)
    );
    assert_eq!(app.borrow().submit_text, "private action input");
    assert!(app.borrow().failure.is_none());
}

#[wasm_bindgen_test]
async fn a_plan_answer_rejected_by_the_selection_fence_is_revoked_once() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = super::jobs_runtime(&source);
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Preview, RequestAccess::ReadOnly)
        .expect("preview ticket");
    let shared = app
        .borrow_mut()
        .begin_request(RequestKind::Detail, RequestAccess::ReadOnly);
    assert!(
        runtime
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
    );
    ticket.shared = Some(shared);
    app.borrow_mut().view = View::Config;

    runtime.finish(
        &ticket,
        BrowserAnswer::Wake {
            result: Ok(Gated::Plan(ops::Plan {
                token: "fenced-plan".to_owned(),
                expires_at: u64::MAX,
                action: "wake".to_owned(),
                summary: "wake host".to_owned(),
                hosts: vec!["worker-1".to_owned()],
                next_step: "confirm".to_owned(),
                jobs: None,
                run_id: None,
                request: WakeRequest::new("worker-1"),
            })),
        },
    );
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["fenced-plan"]);
}

#[wasm_bindgen_test]
async fn a_rejected_submit_plan_is_revoked_once() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = super::jobs_runtime(&source);
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Preview, RequestAccess::ReadOnly)
        .expect("preview ticket");
    let shared = app
        .borrow_mut()
        .begin_request(RequestKind::Detail, RequestAccess::ReadOnly);
    assert!(
        runtime
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
    );
    ticket.shared = Some(shared);
    let request = SubmitRequest::text("[job]", "once");
    runtime.finish(
        &ticket,
        BrowserAnswer::Submit {
            request: request.clone(),
            result: Ok(Gated::Plan(ops::Plan {
                token: "invalid-submit-plan".to_owned(),
                expires_at: u64::MAX,
                action: "submit".to_owned(),
                summary: "submit manifest".to_owned(),
                hosts: vec!["worker-1".to_owned()],
                next_step: "confirm".to_owned(),
                jobs: None,
                run_id: None,
                request,
            })),
        },
    );
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["invalid-submit-plan"]);
    assert!(app.borrow().failure.is_some());
}

#[wasm_bindgen_test]
async fn logout_revokes_held_plans_before_dropping_the_source() {
    let (source, revoked) = RecordingOps::new(None);
    let (_, runtime) = planned_wake_runtime(&source);
    runtime
        .queued_revokes
        .borrow_mut()
        .push_back("queued-plan".to_owned());
    runtime.forget_token();
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["queued-plan", "wake-plan"]);
    assert!(runtime.ops.borrow().is_none());
}

/// A revocation waits only behind another revocation. Neither a full read
/// cap nor a selection change may lose one: as a deferred read it was
/// refused at the cap, and the second replaced the first in the book.
#[wasm_bindgen_test]
async fn revocations_refused_behind_reads_and_each_other_all_reach_the_server() {
    let (source, revoked) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    for slot in [
        RequestSlot::Fleet,
        RequestSlot::Jobs,
        RequestSlot::Logs,
        RequestSlot::Sessions,
    ] {
        runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), slot, RequestAccess::ReadOnly)
            .expect("a read below the cap");
    }

    runtime.dispatch(Effect::RevokePlan {
        token: "first".to_owned(),
    });
    runtime.dispatch(Effect::RevokePlan {
        token: "second".to_owned(),
    });
    app.borrow_mut().view = View::Jobs;
    runtime.book.borrow_mut().observe(&app.borrow());
    super::settle().await;

    assert_eq!(revoked.borrow().as_slice(), ["first", "second"]);
}

fn revoking_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    (app, runtime)
}

fn approved_action_ticket(
    app: &Rc<RefCell<App>>,
    runtime: &EffectExecutor,
) -> super::RequestTicket {
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
        .expect("approved action ticket");
    ticket.approved_plan_token = Some("approved".to_owned());
    let shared = app.borrow_mut().begin_request(
        super::shared_request_kind(RequestSlot::Action),
        RequestAccess::Mutating,
    );
    assert!(
        runtime
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
    );
    ticket.shared = Some(shared);
    ticket
}

#[wasm_bindgen_test]
async fn failed_approved_request_revokes_its_token_once() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = revoking_runtime(&source);
    let ticket = approved_action_ticket(&app, &runtime);
    runtime.finish(
        &ticket,
        BrowserAnswer::Cancel {
            result: Err(OpsError::refused("failed")),
        },
    );
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["approved"]);
}

#[wasm_bindgen_test]
async fn successful_approved_request_does_not_revoke_its_token() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = revoking_runtime(&source);
    let ticket = approved_action_ticket(&app, &runtime);
    runtime.finish(
        &ticket,
        BrowserAnswer::Run {
            result: Ok(RunAnswer::Rows(Vec::new())),
            outcomes: Vec::new(),
            host_set: "work".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
        },
    );
    super::settle().await;
    assert!(revoked.borrow().is_empty());
}

#[wasm_bindgen_test]
async fn logout_during_approved_request_revokes_through_live_source() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = revoking_runtime(&source);
    let _ticket = approved_action_ticket(&app, &runtime);
    runtime.forget_token();
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["approved"]);
}

/// A repeat of the revocation in flight is the same withdrawal, not a
/// second one queued to run after it.
#[wasm_bindgen_test]
async fn a_revocation_repeated_while_in_flight_is_sent_once() {
    let (source, revoked) = RecordingOps::new(None);
    let (_, runtime) = revoking_runtime(&source);
    for _ in 0..2 {
        runtime.dispatch(Effect::RevokePlan {
            token: "plan".to_owned(),
        });
    }
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["plan"]);
}

/// Past the queue bound the oldest waiting revocation is dropped, visibly;
/// every other one still reaches the server in order.
#[wasm_bindgen_test]
async fn a_revocation_queue_past_its_bound_drops_only_the_oldest_waiting() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = revoking_runtime(&source);
    let tokens: Vec<String> = (0..=super::MAX_QUEUED_REVOKES + 1)
        .map(|index| format!("plan-{index}"))
        .collect();
    for token in &tokens {
        runtime.dispatch(Effect::RevokePlan {
            token: token.clone(),
        });
    }
    assert_eq!(app.borrow().status, super::REVOKE_QUEUE_DROPPED);
    super::settle().await;
    // The first is in flight, so the queue overflows by one and drops the
    // oldest waiting token, the second.
    let mut expected = tokens.clone();
    expected.remove(1);
    assert_eq!(revoked.borrow().as_slice(), expected.as_slice());
}

/// A source swap aborts the revocation in flight before the server may
/// have seen it, and the new source sends it instead.
#[wasm_bindgen_test]
async fn a_revocation_cancelled_by_a_source_swap_is_sent_by_the_new_source() {
    let (old, old_revoked) = RecordingOps::new(None);
    let (new, new_revoked) = RecordingOps::new(None);
    let (_, runtime) = revoking_runtime(&old);
    runtime.dispatch(Effect::RevokePlan {
        token: "plan".to_owned(),
    });
    let replacement: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&new);
    runtime.replace_source(Some(replacement));
    super::settle().await;
    assert!(
        old_revoked.borrow().is_empty(),
        "{:?}",
        old_revoked.borrow()
    );
    assert_eq!(new_revoked.borrow().as_slice(), ["plan"]);
}

/// A swap that resends the revocation it aborted keeps the queue bound:
/// with the queue full, the aborted one (the oldest, which may already
/// have reached the old source) is dropped, visibly, and the rest go out.
#[wasm_bindgen_test]
async fn a_revocation_resent_after_a_source_swap_respects_the_queue_bound() {
    let (old, old_revoked) = RecordingOps::new(None);
    let (new, new_revoked) = RecordingOps::new(None);
    let (app, runtime) = revoking_runtime(&old);
    let tokens: Vec<String> = (0..=super::MAX_QUEUED_REVOKES)
        .map(|index| format!("plan-{index}"))
        .collect();
    for token in &tokens {
        runtime.dispatch(Effect::RevokePlan {
            token: token.clone(),
        });
    }
    assert_ne!(app.borrow().status, super::REVOKE_QUEUE_DROPPED);
    let replacement: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&new);
    runtime.replace_source(Some(replacement));
    assert_eq!(app.borrow().status, super::REVOKE_QUEUE_DROPPED);
    assert!(runtime.queued_revokes.borrow().len() <= super::MAX_QUEUED_REVOKES);
    super::settle().await;
    assert!(old_revoked.borrow().is_empty());
    assert_eq!(new_revoked.borrow().as_slice(), &tokens[1..]);
}

async fn wait_ms(ms: i32) {
    let promise = Promise::new(&mut |resolve, _| {
        web_sys::window()
            .expect("a window")
            .set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, ms)
            .expect("a timer");
    });
    JsFuture::from(promise).await.expect("the timer fires");
}

fn first_retry_ms() -> i32 {
    i32::try_from(app::REVOKE_RETRY_DELAYS[0].as_millis()).unwrap()
}

/// A revocation that fails retryably goes out again after its wait,
/// instead of leaving the plan live for its whole TTL.
#[wasm_bindgen_test]
async fn a_revocation_that_fails_retryably_is_sent_again_after_its_wait() {
    let (source, revoked) = RecordingOps::new(None);
    source.revoke_transient_failures.set(1);
    let (app, runtime) = revoking_runtime(&source);
    runtime.dispatch(Effect::RevokePlan {
        token: "plan".to_owned(),
    });
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["plan"]);
    assert!(
        app.borrow().status.contains("retrying in 2s"),
        "{}",
        app.borrow().status
    );
    wait_ms(first_retry_ms() - 500).await;
    assert_eq!(revoked.borrow().len(), 1, "retried before its wait");
    wait_ms(700).await;
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["plan", "plan"]);
    assert!(!runtime.revoke_retries.borrow().waiting("plan"));
}

/// Logout sends a waiting retry once, and the timer it leaves behind does
/// not send it again.
#[wasm_bindgen_test]
async fn logout_sends_a_waiting_revocation_retry_once() {
    let (source, revoked) = RecordingOps::new(None);
    source.revoke_transient_failures.set(1);
    let (_, runtime) = revoking_runtime(&source);
    runtime.dispatch(Effect::RevokePlan {
        token: "plan".to_owned(),
    });
    super::settle().await;
    runtime.forget_token();
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["plan", "plan"]);
    wait_ms(first_retry_ms() + 200).await;
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["plan", "plan"]);
}

/// Logout aborts the revocation in flight; the last revocations it sends
/// before dropping the source include that one.
#[wasm_bindgen_test]
async fn logout_resends_the_revocation_it_aborts() {
    let (source, revoked) = RecordingOps::new(None);
    let (_, runtime) = revoking_runtime(&source);
    runtime.dispatch(Effect::RevokePlan {
        token: "plan".to_owned(),
    });
    runtime.forget_token();
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["plan"]);
}

/// The wipe runs after every completed mutation, while another plan may
/// still be on screen awaiting its `y`. It revokes the Run and Submit
/// plans it drops and never the plan it keeps, whose approval would
/// otherwise fail as unknown.
#[wasm_bindgen_test]
async fn private_wipe_revokes_only_the_plans_it_drops() {
    let (source, revoked) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.confirmation = Some(ConfirmationMeta {
        plan_token: Some("sync-plan".to_owned()),
        expires_at: Some(u64::MAX),
        action: Some("sync".to_owned()),
    });
    initial.pending_plan = Some(spacedeck_tui::PendingPlan::Sync(SyncRequest {
        profile: "code".to_owned(),
        on: None,
        plan_only: false,
        plan_token: Some("sync-plan".to_owned()),
    }));
    initial.submit_plan_token = Some("submit-plan".to_owned());
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));

    runtime.clear_private_state();
    super::settle().await;

    assert_eq!(revoked.borrow().as_slice(), ["submit-plan"]);
    assert_eq!(
        app.borrow()
            .confirmation
            .as_ref()
            .and_then(|confirmation| confirmation.plan_token.as_deref()),
        Some("sync-plan")
    );
}

/// A wipe's revocation that fails transiently is sent again after its
/// wait, like one through the request book, and the kept plan is still
/// never revoked.
#[wasm_bindgen_test]
async fn a_wipe_revocation_that_fails_retryably_is_sent_again() {
    let (source, revoked) = RecordingOps::new(None);
    source.revoke_transient_failures.set(1);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.confirmation = Some(ConfirmationMeta {
        plan_token: Some("sync-plan".to_owned()),
        expires_at: Some(u64::MAX),
        action: Some("sync".to_owned()),
    });
    initial.pending_plan = Some(spacedeck_tui::PendingPlan::Sync(SyncRequest {
        profile: "code".to_owned(),
        on: None,
        plan_only: false,
        plan_token: Some("sync-plan".to_owned()),
    }));
    initial.submit_plan_token = Some("submit-plan".to_owned());
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));

    runtime.clear_private_state();
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["submit-plan"]);
    assert!(
        app.borrow().status.contains("retrying in 2s"),
        "{}",
        app.borrow().status
    );

    wait_ms(first_retry_ms() + 200).await;
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["submit-plan", "submit-plan"]);
    assert!(!runtime.revoke_retries.borrow().waiting("submit-plan"));
}

fn test_plan<R>(token: &str, run_id: Option<String>, request: R) -> ops::Plan<R> {
    ops::Plan {
        token: token.to_owned(),
        expires_at: u64::MAX,
        action: "test".to_owned(),
        summary: "test preview".to_owned(),
        hosts: vec!["worker-1".to_owned()],
        next_step: "confirm".to_owned(),
        jobs: None,
        run_id,
        request,
    }
}

/// Keeps every plan variant on the same finish path for this regression.
#[allow(clippy::too_many_lines)]
#[wasm_bindgen_test]
async fn every_accepted_plan_answer_is_retained_without_revocation() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Config;
    let app = Rc::new(RefCell::new(initial));
    let (source, revoked) = RecordingOps::new(None);
    let ops: Rc<dyn FleetOps> = source;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let submit = SubmitRequest {
        run_id: Some("run-id".to_owned()),
        ..SubmitRequest::text("[job]", "once")
    };
    let resume = ResumeRequest {
        run_id: Some("run-id".to_owned()),
        ..ResumeRequest::new("manifest")
    };
    let cancel = CancelRequest::new("job-id");
    let wake = WakeRequest::new("worker-1");
    let watch_control = WatchControlId::try_new("browser-test-control").expect("watch identity");
    let watch_request = WatchStartRequest {
        control_id: watch_control,
        spec: WatchSpec::Sync(SyncWatchSpec {
            profile: "code".to_owned(),
            on: None,
        }),
        plan_only: true,
        plan_token: None,
        snapshot: None,
    };
    let answers = vec![
        BrowserAnswer::Run {
            result: Ok(RunAnswer::NeedsConfirmation {
                token: "run-plan".to_owned(),
                expires_at: u64::MAX,
                summary: "run command".to_owned(),
            }),
            outcomes: Vec::new(),
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
        },
        BrowserAnswer::Sync {
            request: SyncRequest::new("code"),
            result: Ok(Gated::Plan(test_plan(
                "sync-plan",
                None,
                SyncRequest::new("code"),
            ))),
        },
        BrowserAnswer::Submit {
            request: submit.clone(),
            result: Ok(Gated::Plan(test_plan(
                "submit-plan",
                Some("run-id".to_owned()),
                submit,
            ))),
        },
        BrowserAnswer::Resume {
            result: Ok(Gated::Plan(test_plan(
                "resume-plan",
                Some("run-id".to_owned()),
                resume,
            ))),
        },
        BrowserAnswer::Cancel {
            result: Ok(Gated::Plan(test_plan("cancel-plan", None, cancel))),
        },
        BrowserAnswer::Wake {
            result: Ok(Gated::Plan(test_plan("wake-plan", None, wake))),
        },
        BrowserAnswer::WatchStart {
            request: watch_request.clone(),
            result: Ok(WatchStartAnswer::Planned {
                plan_token: "watch-plan".to_owned(),
                expires_at: u64::MAX,
                summary: "start watch".to_owned(),
                request: watch_request,
            }),
        },
    ];
    for answer in answers {
        let token = super::answer_plan_token(&answer).expect("plan token extracted");
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
            .expect("action ticket");
        let shared = app
            .borrow_mut()
            .begin_request(RequestKind::Action, RequestAccess::Mutating);
        assert!(
            runtime
                .book
                .borrow_mut()
                .attach_shared(&ticket, shared.clone())
        );
        ticket.shared = Some(shared);
        runtime.finish(&ticket, answer);
        super::settle().await;
        let pending = runtime.pending.borrow();
        assert!(super::pending_has_token(&pending, &token), "{token}");
        assert!(super::held_plan_tokens(&app.borrow(), &pending).contains(&token));
        assert!(
            revoked.borrow().is_empty(),
            "accepted token revoked: {token}"
        );
    }
    assert_eq!(
        super::held_plan_tokens(&app.borrow(), &runtime.pending.borrow()).len(),
        7
    );
}

#[wasm_bindgen_test]
async fn wake_confirmation_scroll_and_approval_do_not_revoke() {
    let (source, revoked) = RecordingOps::new(None);
    let (app, runtime) = planned_wake_runtime(&source);
    for key in [Key::Char('j'), Key::Down, Key::Char('d'), Key::Char('u')] {
        runtime.key(key);
    }
    assert!(revoked.borrow().is_empty());
    assert!(runtime.pending.borrow().wake.is_some());
    assert!(matches!(app.borrow().overlay, Overlay::Confirm { .. }));

    runtime.key(Key::Char('y'));
    super::settle().await;

    let wakes = source.canned.wakes.lock().unwrap();
    let [wake] = wakes.as_slice() else {
        panic!("expected 1 wake request, got {}", wakes.len());
    };
    assert!(!wake.plan_only);
    assert_eq!(wake.plan_token.as_deref(), Some("wake-plan"));
    // This fake refuses the approved wake, so the approval it carried is
    // withdrawn once afterwards; approval itself revoked nothing.
    assert_eq!(revoked.borrow().as_slice(), ["wake-plan"]);
}

#[wasm_bindgen_test]
async fn a_failed_cancelled_wake_revoke_stays_visible() {
    let (source, revoked) = RecordingOps::new(Some("revoke failed"));
    let (app, runtime) = planned_wake_runtime(&source);
    runtime.key(Key::Esc);
    super::settle().await;

    assert_eq!(revoked.borrow().as_slice(), ["wake-plan"]);
    assert!(
        app.borrow()
            .failure
            .as_deref()
            .is_some_and(|failure| failure.contains("revoke failed"))
    );
    assert!(source.canned.wakes.lock().unwrap().is_empty());
}

fn watch_runtime(source: &Rc<RecordingOps>, active: bool) -> (Rc<RefCell<App>>, EffectExecutor) {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Sync;
    initial.watch_control_id = Some(WatchControlId::try_new("browser-watch-control").unwrap());
    if active {
        initial.watch_operation = Some("watch-operation".to_owned());
        initial.watch_lifecycle = Some(WatchLifecycle::Running);
    }
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    (app, runtime)
}

#[wasm_bindgen_test]
async fn logout_stops_owned_watch_and_clears_control_identity() {
    let storage = super::fresh_storage();
    storage.set_item(TOKEN_KEY, "synthetic-token").unwrap();
    let root = web_sys::window()
        .unwrap()
        .document()
        .unwrap()
        .document_element()
        .unwrap();
    root.set_attribute(super::WATCH_CONTROL_ATTRIBUTE, "browser-watch-control")
        .unwrap();
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = watch_runtime(&source, true);
    // Startup uses the same shell-generated bytes for idempotency. This
    // alias must not retain a forgotten watch credential in the app.
    {
        let mut app = app.borrow_mut();
        "browser-watch-control".clone_into(&mut app.session_nonce);
        app.profiles = ["watched", "other"]
            .map(|name| SyncRow {
                name: name.to_owned(),
                direction: "push".to_owned(),
                host_set: "@all".to_owned(),
            })
            .to_vec();
        app.sync_state
            .insert("watched".to_owned(), "watching".to_owned());
        app.profile_cursor = 1;
    }
    "synthetic-token".clone_into(&mut runtime.saved_token.borrow_mut());
    runtime.forget_token();
    assert!(runtime.ops.borrow().is_none());
    assert!(runtime.saved_token.borrow().is_empty());
    assert!(app.borrow().watch_control_id.is_none());
    assert!(app.borrow().watch_operation.is_none());
    assert!(app.borrow().watch_lifecycle.is_none());
    assert!(app.borrow().session_nonce.is_empty());
    assert!(app.borrow().sync_state.is_empty());
    assert_eq!(storage.get_item(TOKEN_KEY).unwrap(), None);
    assert!(root.get_attribute(super::WATCH_CONTROL_ATTRIBUTE).is_none());
    super::settle().await;
    {
        let stopped = source.stopped.borrow();
        let [stop] = stopped.as_slice() else {
            panic!("expected 1 stopped watch, got {}", stopped.len());
        };
        assert_eq!(stop.operation_id, "watch-operation");
    }
    assert!(
        app.borrow()
            .status
            .contains("Server acknowledged the watch stop.")
    );
    let mut terminal = Terminal::new(TestBackend::new(110, 20)).unwrap();
    terminal
        .draw(|frame| view::draw(frame, &app.borrow()))
        .unwrap();
    let frame: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(Cell::symbol)
        .collect();
    assert!(
        frame.contains("Server acknowledged the watch stop."),
        "{frame}"
    );
    assert!(!frame.contains("browser-watch-control"));
    assert!(frame.contains("watched") && frame.contains("other"));
    assert!(!frame.contains("watching"), "{frame}");
    wasm_bindgen_test::console_log!("logout 110x20 frame: {}", frame);
    runtime.forget_token();
    super::settle().await;
    assert_eq!(
        source.stopped.borrow().len(),
        1,
        "repeated logout is idempotent"
    );
}

#[wasm_bindgen_test]
async fn logout_watch_failure_and_gang_detach_remain_truthful() {
    for detached in [false, true] {
        let (source, _) = RecordingOps::new(None);
        source.stop_error.set(!detached);
        source.stop_detached.set(detached);
        let (app, runtime) = watch_runtime(&source, true);
        runtime.forget_token();
        super::settle().await;
        let app = app.borrow();
        assert!(app.watch_control_id.is_none());
        assert!(app.watch_lifecycle.is_none());
        assert!(app.status.contains(if detached {
            "Jobs remain running."
        } else {
            "Could not confirm the watch stopped. Check its status."
        }));
        assert!(!app.status.contains("Server acknowledged the watch stop."));
    }
}

#[wasm_bindgen_test]
async fn logout_stops_a_start_acknowledged_after_logout() {
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = watch_runtime(&source, false);
    runtime.dispatch(Effect::WatchStart {
        profile: "code".to_owned(),
        on: None,
        plan: true,
    });
    super::settle().await;
    assert!(runtime.pending.borrow().watch.is_some());
    let (send, receive) = oneshot::channel();
    *source.start_release.borrow_mut() = Some(receive);
    runtime.key(Key::Char('y'));
    super::settle().await;
    {
        let starts = source.starts.borrow();
        let [_, second] = starts.as_slice() else {
            panic!("expected 2 watch starts, got {}", starts.len());
        };
        assert!(!second.plan_only);
    }
    runtime.forget_token();
    assert!(app.borrow().watch_control_id.is_none());
    send.send(()).unwrap();
    super::settle().await;
    {
        let stopped = source.stopped.borrow();
        let [stop] = stopped.as_slice() else {
            panic!("expected 1 stopped watch, got {}", stopped.len());
        };
        assert_eq!(stop.operation_id, "late-watch");
    }
    assert!(app.borrow().watch_operation.is_none());
    assert!(app.borrow().watch_control_id.is_none());
    assert!(!app.borrow().busy);
    assert!(runtime.ops.borrow().is_none());
}

#[wasm_bindgen_test]
async fn logout_before_a_start_is_polled_sends_no_request() {
    let (source, _) = RecordingOps::new(None);
    let (_, runtime) = watch_runtime(&source, false);
    runtime.dispatch(Effect::WatchStart {
        profile: "code".to_owned(),
        on: None,
        plan: true,
    });
    runtime.forget_token();
    super::settle().await;
    assert!(source.starts.borrow().is_empty());
    assert!(source.stopped.borrow().is_empty());
}

#[wasm_bindgen_test]
async fn watch_cleanup_timeout_drops_credentials_and_late_replies_are_fenced() {
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = super::tokenless_runtime();
    let request = WatchControlRequest::new(
        "watch",
        WatchControlId::try_new("browser-test-control").unwrap(),
    )
    .unwrap();
    let (send, receive) = oneshot::channel();
    *source.stop_release.borrow_mut() = Some(receive);
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    runtime.cleanup_watch(ops, request.clone(), 1);
    super::settle().await;
    assert!(
        send.is_canceled(),
        "timed-out cleanup must drop the authenticated operation"
    );
    assert!(app.borrow().status.contains(
        "Could not confirm the watch stopped. Check its status. Heartbeats can keep it active."
    ));

    let (send, receive) = oneshot::channel();
    *source.stop_release.borrow_mut() = Some(receive);
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    runtime.cleanup_watch(Rc::clone(&ops), request, 5000);
    super::settle().await;
    runtime.replace_source(Some(ops));
    "new connection".clone_into(&mut app.borrow_mut().status);
    send.send(()).unwrap();
    super::settle().await;
    assert_eq!(app.borrow().status, "new connection");
    assert!(app.borrow().watch_control_id.is_none());
}

#[wasm_bindgen_test]
async fn explicit_plan_revoke_and_watch_stop_keep_their_own_actions() {
    let (source, revoked) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Config;
    initial.config_pane = 2;
    initial.config_plans.push(PlanRow {
        token: "explicit-plan".to_owned(),
        action: "wake".to_owned(),
        summary: "wake refused".to_owned(),
        expires_in: 10,
    });
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    runtime.key(Key::Char('x'));
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["explicit-plan"]);

    let control_id =
        WatchControlId::try_new("browser-watch-control").expect("valid browser watch id");
    {
        let mut app = app.borrow_mut();
        app.view = View::Sync;
        app.watch_operation = Some("watch-operation".to_owned());
        app.watch_control_id = Some(control_id);
        app.watch_lifecycle = Some(WatchLifecycle::Running);
    }
    runtime.dispatch(Effect::WatchStop);
    super::settle().await;
    let stopped = source.stopped.borrow();
    let [stop] = stopped.as_slice() else {
        panic!("expected 1 stopped watch, got {}", stopped.len());
    };
    assert_eq!(stop.operation_id, "watch-operation");
    assert!(app.borrow().watch_operation.is_none());
    assert!(app.borrow().status.contains("watch stopped"));
    assert_eq!(revoked.borrow().as_slice(), ["explicit-plan"]);
}

#[wasm_bindgen_test]
async fn sync_watch_with_unexpected_snapshot_is_stopped_before_refusal() {
    let (source, _) = RecordingOps::new(None);
    *source.start_snapshot.borrow_mut() = Some(GangWatchSnapshot {
        manifest_id: "unexpected-gang".to_owned(),
        run_id: None,
        found_on: "work-1".to_owned(),
        members: Vec::new(),
        policy: WatchPolicy::Kill,
        grace_secs: 30,
    });
    let (app, runtime) = watch_runtime(&source, false);
    runtime.dispatch(Effect::WatchStart {
        profile: "code".to_owned(),
        on: None,
        plan: true,
    });
    super::settle().await;
    runtime.key(Key::Char('y'));
    super::settle().await;
    let starts = source.starts.borrow();
    let [_, second_start] = starts.as_slice() else {
        panic!("expected 2 watch starts, got {}", starts.len());
    };
    let stopped = source.stopped.borrow();
    let [stop] = stopped.as_slice() else {
        panic!(
            "malformed admitted sync watch must be stopped (got {})",
            stopped.len()
        );
    };
    assert_eq!(stop.operation_id, "late-watch");
    assert_eq!(stop.control_id, second_start.control_id);
    assert!(app.borrow().watch_operation.is_none());
    assert!(app.borrow().failure.is_some());
}

#[wasm_bindgen_test]
async fn execute_watch_gang_start_plans_and_rejects_invalid_run_id() {
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = watch_runtime(&source, false);

    runtime.dispatch(Effect::WatchGangStart {
        gang_id: "study-42".to_owned(),
        run_id: Some("not-a-run-id".to_owned()),
        on: "@all".to_owned(),
        plan: true,
    });
    super::settle().await;
    assert!(
        app.borrow()
            .failure
            .as_deref()
            .is_some_and(|failure| failure.contains("invalid coordinated run selector"))
    );
    assert!(source.starts.borrow().is_empty());

    let run_id = "a".repeat(64);
    runtime.dispatch(Effect::WatchGangStart {
        gang_id: "study-42".to_owned(),
        run_id: Some(run_id),
        on: "@all".to_owned(),
        plan: true,
    });
    super::settle().await;
    assert_eq!(source.starts.borrow().len(), 1);
}

/// A direct revocation can change the status line after the frame that sent
/// it, so its end asks for a frame; one the source swap has fenced out
/// changed nothing on screen and asks for none.
#[wasm_bindgen_test]
async fn a_direct_revocation_repaints_only_for_the_source_that_sent_it() {
    let (source, revoked) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Jobs;
    initial.submit_plan_token = Some("current-plan".to_owned());
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(&source);
    let runtime = EffectExecutor::new(
        Rc::clone(&app),
        Rc::new(RefCell::new(Some(Rc::clone(&ops)))),
    );

    runtime.clear_private_state();
    runtime.dirty.set(false);
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["current-plan"]);
    assert!(
        runtime.dirty.get(),
        "the finished revocation asks for a frame"
    );

    app.borrow_mut().submit_plan_token = Some("fenced-plan".to_owned());
    runtime.clear_private_state();
    runtime.replace_source(Some(ops));
    runtime.dirty.set(false);
    super::settle().await;
    assert_eq!(revoked.borrow().as_slice(), ["current-plan", "fenced-plan"]);
    assert!(
        !runtime.dirty.get(),
        "a revocation from the replaced source asks for no frame"
    );
}
