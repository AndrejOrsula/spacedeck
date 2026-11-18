//! Host-runnable tests of the request book, plan spending and answer absorption.

use crate::execute::BrowserAnswer;
use crate::executor::{EffectExecutor, RefreshMode};
use crate::frame::EinkThrottle;
use crate::plans::{PendingPlan, PendingPlans};
use crate::requests::{RequestBook, RequestKindInfo, RequestSlot, SelectionSnapshot};
use crate::{absorb, execute, plans, requests};
use spacedeck::run::RunId;
use spacedeck::session::Backend;
use spacedeck_tui::adapter::Freshness;
use spacedeck_tui::app::{
    ConfirmationMeta, Face, Input, InputKind, Overlay, RequestKind, RunField,
};
use spacedeck_tui::ops::{
    CancelRequest, CannedOps, GangWatchMember, GangWatchSnapshot, GangWatchSpec, OpsError,
    ResumeRequest, RunAnswer, SubmitRequest, SyncRequest, SyncRow, SyncWatchSpec, WakeRequest,
    WatchControlId, WatchKind, WatchLifecycle, WatchPolicy, WatchSpec, WatchStartAnswer,
    WatchStartRequest, WatchStatus, WatchStopped,
};
use spacedeck_tui::{App, Effect, ExecTarget, FleetOps, Key, Placement, RequestAccess, View, app};
use std::cell::RefCell;
use std::rc::Rc;

#[test]
fn refresh_mode_controls_deadline_rescheduling() {
    let mut initial = App::new(Vec::new());
    initial.view = View::Config;
    let app = Rc::new(RefCell::new(initial));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));

    runtime.refresh_due_at(RefreshMode::IfDue, Some(10_000));
    let scheduled = app
        .borrow()
        .refresh_deadline_ms
        .expect("a due refresh schedules the next deadline");
    runtime.refresh_due_at(RefreshMode::IfDue, Some(10_001));
    assert_eq!(app.borrow().refresh_deadline_ms, Some(scheduled));

    runtime.refresh_due_at(RefreshMode::Force, Some(10_001));
    assert!(
        app.borrow().refresh_deadline_ms.unwrap() > scheduled,
        "a forced refresh reschedules from its current time"
    );
}

#[test]
fn selection_change_rejects_an_answer_for_the_old_row() {
    let mut app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    let ticket = book
        .begin(&app, RequestSlot::Fleet, RequestAccess::ReadOnly)
        .expect("the first read starts");

    app.view = View::Jobs;
    assert!(!book.is_current(&app, &ticket));
    assert!(book.finish(&ticket));
    assert!(!book.busy());
}

#[test]
fn inline_submit_text_is_part_of_the_preview_selection_fence() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.overlay = Overlay::Submit;
    app.submit_text = "old".to_owned();
    let mut book = RequestBook::new(true);
    let ticket = book
        .begin(&app, RequestSlot::Preview, RequestAccess::ReadOnly)
        .expect("the submit preview starts");

    app.submit_text = "new".to_owned();
    assert!(!book.is_current(&app, &ticket));
}

#[test]
fn a_completed_mutation_invalidates_reads_started_before_it() {
    let app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    let read = book
        .begin(&app, RequestSlot::Fleet, RequestAccess::ReadOnly)
        .expect("the read starts");
    let action = book
        .begin(&app, RequestSlot::Action, RequestAccess::Mutating)
        .expect("the action starts beside the read");

    assert!(book.finish(&action));
    book.complete_mutation(&action);
    assert!(!book.is_current(&app, &read));
    assert!(book.finish(&read));
    assert!(!book.busy());
}

#[test]
fn unrelated_completion_does_not_clear_busy_state() {
    let app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    let fleet = book
        .begin(&app, RequestSlot::Fleet, RequestAccess::ReadOnly)
        .expect("fleet starts");
    let jobs = book
        .begin(&app, RequestSlot::Jobs, RequestAccess::ReadOnly)
        .expect("jobs starts");

    assert!(book.finish(&fleet));
    assert!(book.busy(), "the jobs request is still active");
    assert!(book.finish(&jobs));
    assert!(!book.busy());
}

#[test]
fn stale_completed_run_keeps_a_newer_private_form_edit() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Run;
    initial.run_command = "true".to_owned();
    initial.run_env = "TOKEN=old".to_owned();
    let app = Rc::new(RefCell::new(initial));
    assert!(matches!(
        app.borrow_mut().on_key(Key::Enter),
        Effect::Run { .. }
    ));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
        .expect("the original run starts");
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
    app.borrow_mut().run_env = "TOKEN=new".to_owned();

    runtime.finish(
        &ticket,
        BrowserAnswer::Run {
            result: Ok(RunAnswer::Rows(Vec::new())),
            outcomes: Vec::new(),
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["TOKEN=old".to_owned()],
        },
    );

    let mut app = app.borrow_mut();
    assert_eq!(app.run_env, "TOKEN=new");
    match app.on_key(Key::Char('!')) {
        Effect::Run { env, .. } => assert!(env.is_empty(), "stale replay: {env:?}"),
        effect => panic!("expected replay effect, got {effect:?}"),
    }
}

#[test]
fn stale_completed_run_keeps_a_same_text_private_form_after_an_aba_edit() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Run;
    initial.run_command = "true".to_owned();
    initial.run_env = "TOKEN=old".to_owned();
    let app = Rc::new(RefCell::new(initial));
    assert!(matches!(
        app.borrow_mut().on_key(Key::Enter),
        Effect::Run { .. }
    ));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
        .expect("the original run starts");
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

    app.borrow_mut().input = Some(Input {
        kind: InputKind::Run(RunField::Env),
        buffer: "TOKEN=old".to_owned(),
    });
    runtime.book.borrow_mut().observe(&app.borrow());
    app.borrow_mut()
        .input
        .as_mut()
        .expect("the environment editor stays open")
        .buffer = "TOKEN=new".to_owned();
    runtime.book.borrow_mut().observe(&app.borrow());
    app.borrow_mut()
        .input
        .as_mut()
        .expect("the environment editor stays open")
        .buffer = "TOKEN=old".to_owned();
    runtime.book.borrow_mut().observe(&app.borrow());
    app.borrow_mut().input = None;
    runtime.book.borrow_mut().observe(&app.borrow());

    runtime.finish(
        &ticket,
        BrowserAnswer::Run {
            result: Err(OpsError::transport("stale completion", false)),
            outcomes: Vec::new(),
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["TOKEN=old".to_owned()],
        },
    );

    assert_eq!(app.borrow().run_env, "TOKEN=old");
    let replay = app.borrow_mut().on_key(Key::Char('!'));
    match replay {
        Effect::Run { env, .. } => assert!(env.is_empty(), "stale replay: {env:?}"),
        effect => panic!("expected replay effect, got {effect:?}"),
    }
}

#[test]
fn stale_completed_run_clears_unchanged_private_form_after_navigation() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Run;
    initial.run_command = "true".to_owned();
    initial.run_env = "TOKEN=old".to_owned();
    let app = Rc::new(RefCell::new(initial));
    assert!(matches!(
        app.borrow_mut().on_key(Key::Enter),
        Effect::Run { .. }
    ));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
        .expect("the original run starts");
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

    app.borrow_mut().view = View::Jobs;
    runtime.book.borrow_mut().observe(&app.borrow());
    runtime.finish(
        &ticket,
        BrowserAnswer::Run {
            result: Err(OpsError::transport("stale completion", false)),
            outcomes: Vec::new(),
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["TOKEN=old".to_owned()],
        },
    );

    assert!(app.borrow().run_env.is_empty());
}

#[test]
fn stale_completed_run_keeps_an_unrelated_command_edit() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Run;
    initial.run_command = "true".to_owned();
    initial.run_env = "TOKEN=old".to_owned();
    let app = Rc::new(RefCell::new(initial));
    assert!(matches!(
        app.borrow_mut().on_key(Key::Enter),
        Effect::Run { .. }
    ));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
        .expect("the original run starts");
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

    app.borrow_mut().input = Some(Input {
        kind: InputKind::Run(RunField::Command),
        buffer: "new command".to_owned(),
    });
    runtime.book.borrow_mut().observe(&app.borrow());
    runtime.finish(
        &ticket,
        BrowserAnswer::Run {
            result: Err(OpsError::transport("stale completion", false)),
            outcomes: Vec::new(),
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["TOKEN=old".to_owned()],
        },
    );

    let app = app.borrow();
    assert!(app.run_env.is_empty());
    assert!(matches!(
        app.input.as_ref().map(|input| &input.kind),
        Some(InputKind::Run(RunField::Command))
    ));
    assert_eq!(
        app.input.as_ref().map(|input| input.buffer.as_str()),
        Some("new command")
    );
}

#[test]
fn private_wipe_drops_submit_plans_and_private_deferred_effects_only() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Jobs;
    initial.overlay = Overlay::Submit;
    initial.submit_text = "[job]\ncommand = [\"true\"]\n".to_owned();
    initial.submit_token = "submit-secret".to_owned();
    initial.submit_plan_lines = vec!["preview".to_owned()];
    initial.submit_plan_token = Some("plan-secret".to_owned());
    initial.submit_plan_expires_at = Some(u64::MAX);
    initial.confirmation = Some(ConfirmationMeta {
        plan_token: Some("plan-secret".to_owned()),
        expires_at: Some(u64::MAX),
        action: Some("submit".to_owned()),
    });
    initial.pending_plan = Some(spacedeck_tui::PendingPlan::Submit(SubmitRequest::text(
        initial.submit_text.clone(),
        initial.submit_token.clone(),
    )));
    let app = Rc::new(RefCell::new(initial));
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
    runtime.pending.borrow_mut().submit = Some(PendingPlan::Submit {
        request: SubmitRequest::text("[job]\ncommand = [\"true\"]\n", "submit-secret"),
        selection: SelectionSnapshot::from_app(&app.borrow()),
        expires_at: u64::MAX,
    });
    runtime.book.borrow_mut().defer(Effect::Submit {
        manifest: "[job]\ncommand = [\"true\"]\n".to_owned(),
        token: "submit-secret".to_owned(),
        on: None,
        plan: true,
    });
    runtime.book.borrow_mut().defer(Effect::RefreshJobs);

    runtime.clear_private_state();

    let app = app.borrow();
    assert!(app.submit_text.is_empty());
    assert!(app.submit_token.is_empty());
    assert!(app.submit_plan_lines.is_empty());
    assert!(app.submit_plan_token.is_none());
    assert!(app.submit_plan_expires_at.is_none());
    assert!(app.pending_plan.is_none());
    assert!(app.confirmation.is_none());
    let book = runtime.book.borrow();
    assert!(
        !book
            .deferred
            .values()
            .any(|effect| matches!(effect, Effect::Submit { .. }))
    );
    assert!(
        book.deferred
            .values()
            .any(|effect| matches!(effect, Effect::RefreshJobs))
    );
    assert!(runtime.pending.borrow().submit.is_none());
}

#[test]
fn private_wipe_removes_run_and_submit_confirmation_effects() {
    for effect in [
        Effect::ConfirmRun {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["TOKEN=private-confirmation".to_owned()],
            plan_token: "run-plan".to_owned(),
        },
        Effect::Submit {
            manifest: "[env]\nTOKEN='private-confirmation'".to_owned(),
            token: "submit-token".to_owned(),
            on: None,
            plan: false,
        },
    ] {
        let mut initial = App::new(Vec::new());
        initial.show_confirmation(
            "private request".to_owned(),
            effect,
            Some("private-plan".to_owned()),
            Some(u64::MAX),
            None,
        );
        let app = Rc::new(RefCell::new(initial));
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));

        runtime.clear_private_state();

        let app = app.borrow();
        assert!(matches!(app.overlay, Overlay::None));
        assert!(app.confirmation.is_none());
    }
}

#[test]
fn private_wipe_preserves_a_non_submit_confirmation() {
    let mut initial = App::new(Vec::new());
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
    let app = Rc::new(RefCell::new(initial));
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));

    runtime.clear_private_state();

    let app = app.borrow();
    assert!(matches!(
        &app.pending_plan,
        Some(spacedeck_tui::PendingPlan::Sync(_))
    ));
    assert_eq!(
        app.confirmation
            .as_ref()
            .and_then(|confirmation| confirmation.action.as_deref()),
        Some("sync")
    );
}

#[test]
fn only_four_reads_can_be_active_and_refreshes_are_coalesced() {
    let app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    for slot in [
        RequestSlot::Fleet,
        RequestSlot::Jobs,
        RequestSlot::Logs,
        RequestSlot::Sessions,
    ] {
        assert!(book.begin(&app, slot, RequestAccess::ReadOnly).is_some());
    }
    assert!(
        book.begin(&app, RequestSlot::Ping, RequestAccess::ReadOnly)
            .is_none()
    );
    book.defer(Effect::RefreshFleet);
    assert_eq!(book.deferred.len(), 1);
    assert!(
        book.begin(&app, RequestSlot::Ping, RequestAccess::ReadOnly)
            .is_none()
    );
    assert_eq!(book.deferred.len(), 1);
}

#[test]
fn a_profile_response_does_not_discard_the_initial_fleet_sweep() {
    let mut app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    let fleet = book
        .begin(&app, RequestSlot::Fleet, RequestAccess::ReadOnly)
        .expect("fleet starts");
    app.profiles.push(SyncRow {
        name: "push-code".to_owned(),
        direction: "push".to_owned(),
        host_set: "@all".to_owned(),
    });
    assert!(book.is_current(&app, &fleet));
}

#[test]
fn four_reads_do_not_drop_a_user_mutation() {
    let app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    for slot in [
        RequestSlot::Fleet,
        RequestSlot::Jobs,
        RequestSlot::Logs,
        RequestSlot::Sessions,
    ] {
        assert!(book.begin(&app, slot, RequestAccess::ReadOnly).is_some());
    }
    assert!(
        book.begin(&app, RequestSlot::Action, RequestAccess::Mutating)
            .is_some()
    );
}

#[test]
fn deferred_reads_keep_their_target_effect() {
    let app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    let _ = book.begin(&app, RequestSlot::Peek, RequestAccess::ReadOnly);
    book.defer(Effect::Peek {
        host: "edge".to_owned(),
        session: "main".to_owned(),
        backend: Backend::Tmux,
    });
    assert_eq!(
        book.take_deferred(),
        Some(Effect::Peek {
            host: "edge".to_owned(),
            session: "main".to_owned(),
            backend: Backend::Tmux,
        })
    );
}

#[test]
fn sessions_list_refreshes_and_session_detail_follows_separately() {
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let ops = Rc::new(RefCell::new(None));
    let runtime = super::EffectExecutor::new(Rc::clone(&app), ops);
    app.borrow_mut().view = View::Sessions;
    assert_eq!(runtime.refresh_effect(), Some(Effect::RefreshSessions));
    app.borrow_mut().overlay = Overlay::Detail {
        title: "edge/main".to_owned(),
        body: Vec::new(),
    };
    app.borrow_mut().last_peek = Some(("edge".to_owned(), "main".to_owned(), Backend::Tmux));
    assert_eq!(
        runtime.refresh_effect(),
        Some(Effect::Peek {
            host: "edge".to_owned(),
            session: "main".to_owned(),
            backend: Backend::Tmux,
        })
    );
    app.borrow_mut().view = View::Fleet;
    assert_eq!(runtime.refresh_effect(), None);
}

#[test]
fn jobs_refresh_renews_an_attached_watch_without_polling_a_finished_one() {
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
    app.borrow_mut().view = View::Jobs;
    assert_eq!(runtime.refresh_effect(), Some(Effect::RefreshJobs));
    assert_eq!(runtime.jobs_watch_effect(), None);

    app.borrow_mut().watch_operation = Some("watch-1".to_owned());
    app.borrow_mut().watch_lifecycle = Some(WatchLifecycle::Running);
    assert_eq!(runtime.jobs_watch_effect(), Some(Effect::WatchHeartbeat));

    app.borrow_mut().watch_lifecycle = Some(WatchLifecycle::Unsupervised);
    assert_eq!(runtime.jobs_watch_effect(), None);
}

#[test]
fn stopping_a_browser_watch_releases_its_control_identity() {
    let mut app = App::new(Vec::new());
    app.watch_operation = Some("watch-1".to_owned());
    app.watch_control_id = Some(WatchControlId::try_new("browser-watch-control").unwrap());
    app.watch_kind = Some(WatchKind::Sync);
    app.watch_gang_id = Some("study-42".to_owned());
    app.watch_lifecycle = Some(WatchLifecycle::Running);

    super::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        super::BrowserAnswer::WatchStop(Ok(WatchStopped {
            operation_id: "watch-1".to_owned(),
            lifecycle: WatchLifecycle::Detached,
            detached: true,
            summary: "watch detached".to_owned(),
        })),
    );

    assert!(app.watch_operation.is_none());
    assert!(app.watch_control_id.is_none());
    assert!(app.watch_kind.is_none());
    assert!(app.watch_gang_id.is_none());
    assert_eq!(app.watch_lifecycle, Some(WatchLifecycle::Detached));
    assert_eq!(app.status, "watch detached");
}

#[test]
fn forgetting_the_token_fences_active_answers_and_clears_queue() {
    let app = App::new(Vec::new());
    let mut book = RequestBook::new(true);
    let ticket = book
        .begin(&app, RequestSlot::Fleet, RequestAccess::ReadOnly)
        .expect("fleet starts");
    book.defer(Effect::RefreshJobs);

    book.forget();
    assert!(!book.busy());
    assert!(book.deferred.is_empty());
    assert!(!book.is_current(&app, &ticket));
}

#[test]
fn clearing_private_request_fences_drops_active_input_copies() {
    let mut initial = App::new(Vec::new());
    initial.view = View::Run;
    initial.run_cwd = "/private".to_owned();
    initial.run_env = "TOKEN=secret".to_owned();
    initial.submit_text = "[job]\ncommand = [\"true\"]\n".to_owned();
    initial.submit_token = "submit-secret".to_owned();
    initial.input = Some(Input {
        kind: InputKind::Run(RunField::Env),
        buffer: "TOKEN=secret".to_owned(),
    });
    let app = Rc::new(RefCell::new(initial));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Fleet, RequestAccess::ReadOnly)
        .expect("the read starts");
    let shared = app
        .borrow_mut()
        .begin_request(RequestKind::Fleet, RequestAccess::ReadOnly);
    let ticket_id = ticket.id;
    let ticket_generation = ticket.selection_generation;
    let shared_id = shared.id;
    let shared_generation = shared.selection_generation;
    assert!(runtime.book.borrow_mut().attach_shared(&ticket, shared));

    runtime.book.borrow_mut().clear_private();
    app.borrow_mut().clear_private_run_state();

    let book = runtime.book.borrow();
    let ticket = book
        .active
        .get(&RequestSlot::Fleet)
        .expect("the request remains fenced");
    assert_eq!(ticket.id, ticket_id);
    assert_eq!(ticket.selection_generation, ticket_generation);
    let selection = &ticket.selection;
    assert!(selection.run_cwd.is_empty());
    assert!(selection.run_env.is_empty());
    assert!(selection.submit_text.is_empty());
    assert!(selection.submit_token.is_empty());
    assert!(selection.input.is_none());
    let shared = ticket
        .shared
        .as_ref()
        .expect("the shared request remains fenced");
    assert_eq!(shared.id, shared_id);
    assert_eq!(shared.selection_generation, shared_generation);
    assert!(
        shared
            .selection
            .run_form
            .as_ref()
            .is_some_and(|form| form.cwd.is_empty() && form.env.is_empty())
    );
    assert!(shared.selection.input.is_none());
}

#[test]
fn browser_never_treats_a_native_manifest_path_as_request_text() {
    // Host tests have no DOM, so the fallback must be refused. In the
    // browser the only accepted source is the explicit textarea/file text.
    assert!(execute::browser_manifest("/server/private/manifest.toml", false).is_err());
    // Inline mode sends the TOML typed into the grid, which is on screen.
    assert_eq!(
        execute::browser_manifest("[job]\ncommand = [\"true\"]\n", true).unwrap(),
        "[job]\ncommand = [\"true\"]\n"
    );
}

#[test]
fn effect_capability_table_classifies_read_routes() {
    let reads = [
        Effect::RefreshFleet,
        Effect::RefreshJobs,
        Effect::FetchLogs,
        Effect::RefreshSessions,
        Effect::Peek {
            host: "edge".to_owned(),
            session: "main".to_owned(),
            backend: Backend::Tmux,
        },
        Effect::HostDetail {
            host: "edge".to_owned(),
        },
        Effect::JobDetail {
            job: "sd-job".to_owned(),
        },
        Effect::History,
        Effect::Plans,
        Effect::Ping {
            host: "edge".to_owned(),
        },
        Effect::FreeSlots,
        Effect::IdleGpus,
        Effect::Ledger,
        Effect::Checks,
        Effect::Sync {
            profile: "code".to_owned(),
            on: None,
            plan: true,
        },
        Effect::Submit {
            manifest: "manifest.toml".to_owned(),
            token: "once".to_owned(),
            on: None,
            plan: true,
        },
        Effect::WatchStart {
            profile: "code".to_owned(),
            on: None,
            plan: true,
        },
        Effect::WatchGangStart {
            gang_id: "study-42".to_owned(),
            run_id: None,
            on: "@all".to_owned(),
            plan: true,
        },
        Effect::WatchHeartbeat,
        Effect::WatchStatus,
    ];
    for effect in reads {
        assert_eq!(
            requests::request_kind(&effect).access,
            RequestAccess::ReadOnly,
            "{effect:?}"
        );
    }
}

#[test]
fn effect_capability_table_classifies_mutating_routes() {
    let mutations = [
        Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
        },
        Effect::ConfirmRun {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
            plan_token: "plan".to_owned(),
        },
        Effect::Cancel {
            job: "sd-job".to_owned(),
        },
        Effect::Wake {
            host: "edge".to_owned(),
        },
        Effect::Sync {
            profile: "code".to_owned(),
            on: None,
            plan: false,
        },
        Effect::Submit {
            manifest: "manifest.toml".to_owned(),
            token: "once".to_owned(),
            on: None,
            plan: false,
        },
        Effect::WatchStart {
            profile: "code".to_owned(),
            on: None,
            plan: false,
        },
        Effect::WatchGangStart {
            gang_id: "study-42".to_owned(),
            run_id: None,
            on: "@all".to_owned(),
            plan: false,
        },
        Effect::WatchStop,
        Effect::Resume {
            manifest: "manifest-id".to_owned(),
            run_id: None,
            on: None,
        },
    ];
    for effect in mutations {
        assert_eq!(
            requests::request_kind(&effect).access,
            RequestAccess::Mutating,
            "{effect:?}"
        );
    }
    // A revocation changes no fleet state, so completing it must not fence
    // in-flight reads; it has its own slot instead of the Action slot.
    assert_eq!(
        requests::request_kind(&Effect::RevokePlan {
            token: "plan".to_owned(),
        }),
        RequestKindInfo {
            slot: RequestSlot::RevokePlan,
            access: RequestAccess::ReadOnly,
        }
    );
}

#[test]
fn native_only_effects_have_a_non_request_slot() {
    let effects = [
        Effect::None,
        Effect::Quit,
        Effect::Exec {
            what: ExecTarget::EditConfig,
            how: Placement::Suspend,
        },
        Effect::Confirm {
            plan: "plan".to_owned(),
            then: Box::new(Effect::None),
        },
        Effect::Yank("text".to_owned()),
        Effect::ProposeHost {
            alias: "edge".to_owned(),
        },
        Effect::WriteHost {
            alias: "edge".to_owned(),
        },
    ];
    for effect in effects {
        assert_eq!(
            requests::request_kind(&effect).access,
            RequestAccess::ReadOnly,
            "{effect:?}"
        );
    }
}

#[test]
fn e_ink_throttle_admits_the_first_frame_immediately() {
    let mut throttle = EinkThrottle::default();
    assert!(throttle.admits(0.0));
    assert!(!throttle.admits(1.0));
    assert!(throttle.admits(super::EINK_REPAINT_MS));
}

#[test]
fn a_submit_plan_is_bound_to_the_exact_text_and_token_request() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let mut planned = SubmitRequest::text("[job]\ncommand = [\"true\"]\n", "once");
    planned.run_id = Some("a".repeat(64));
    planned.plan_only = false;
    planned.plan_token = Some("plan-token".to_owned());
    let pending = Rc::new(RefCell::new(PendingPlans {
        submit: Some(PendingPlan::Submit {
            request: planned,
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));
    let mut same = SubmitRequest::text("[job]\ncommand = [\"true\"]\n", "once");
    assert_eq!(
        plans::take_submit_plan(&pending, &mut same, &selection),
        Ok(Some("plan-token".to_owned()))
    );
    assert_eq!(same.run_id.as_deref(), Some("a".repeat(64).as_str()));

    let mut planned = SubmitRequest::text("old", "once");
    planned.plan_only = false;
    planned.plan_token = Some("must-not-spend".to_owned());
    let changed = PendingPlans {
        submit: Some(PendingPlan::Submit {
            request: planned,
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    };
    let pending = Rc::new(RefCell::new(changed));
    let mut changed_request = SubmitRequest::text("new", "once");
    let error = plans::take_submit_plan(&pending, &mut changed_request, &selection)
        .expect_err("changed text must refuse the old plan");
    assert!(error.message.contains("fresh plan"), "{}", error.message);
}

#[test]
fn a_run_confirmation_is_bound_to_the_exact_command_and_selection() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let pending = Rc::new(RefCell::new(PendingPlans {
        run: Some(PendingPlan::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
            token: "plan-token".to_owned(),
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));
    assert!(
        plans::take_run_plan(
            &pending,
            "@all",
            &["true".to_owned()],
            None,
            &[],
            "plan-token",
            &selection,
        )
        .is_ok()
    );

    let changed = PendingPlans {
        run: Some(PendingPlan::Run {
            host_set: "@all".to_owned(),
            command: vec!["rm".to_owned(), "-rf".to_owned(), "/".to_owned()],
            cwd: None,
            env: Vec::new(),
            token: "must-not-spend".to_owned(),
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    };
    let pending = Rc::new(RefCell::new(changed));
    let error = plans::take_run_plan(
        &pending,
        "@all",
        &["true".to_owned()],
        None,
        &[],
        "must-not-spend",
        &selection,
    )
    .expect_err("changed command must refuse the old plan");
    assert!(error.message.contains("fresh plan"), "{}", error.message);
}

#[test]
fn cancel_and_wake_confirmations_are_bound_to_the_selected_request() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let mut cancel = CancelRequest::new("job-1");
    cancel.plan_only = false;
    cancel.plan_token = Some("cancel-token".to_owned());
    let mut wake = WakeRequest::new("edge");
    wake.plan_only = false;
    wake.plan_token = Some("wake-token".to_owned());
    let pending = Rc::new(RefCell::new(PendingPlans {
        cancel: Some(PendingPlan::Cancel {
            request: cancel,
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        wake: Some(PendingPlan::Wake {
            request: wake,
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));

    assert_eq!(
        plans::take_cancel_plan(&pending, &CancelRequest::new("job-1"), &selection),
        Ok(Some("cancel-token".to_owned()))
    );
    assert_eq!(
        plans::take_wake_plan(&pending, &WakeRequest::new("edge"), &selection),
        Ok(Some("wake-token".to_owned()))
    );

    let changed = PendingPlans {
        cancel: Some(PendingPlan::Cancel {
            request: CancelRequest {
                job: "job-2".to_owned(),
                plan_only: false,
                plan_token: Some("must-not-spend".to_owned()),
            },
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    };
    let pending = Rc::new(RefCell::new(changed));
    let error = plans::take_cancel_plan(&pending, &CancelRequest::new("job-1"), &selection)
        .expect_err("changed job must refuse the old plan");
    assert!(error.message.contains("fresh plan"), "{}", error.message);
}

#[test]
fn a_resume_confirmation_is_bound_to_its_narrowing() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let mut planned = ResumeRequest::new("manifest-id");
    planned.run_id = Some("a".repeat(64));
    planned.on = Some("@work".to_owned());
    planned.plan_only = false;
    planned.plan_token = Some("resume-token".to_owned());
    let pending = Rc::new(RefCell::new(PendingPlans {
        resume: Some(PendingPlan::Resume {
            request: planned,
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));

    let mut request = ResumeRequest::new("manifest-id");
    request.run_id = Some("a".repeat(64));
    request.on = Some("@work".to_owned());
    assert_eq!(
        super::take_resume_plan(&pending, &request, &selection),
        Ok(Some("resume-token".to_owned()))
    );

    let mut changed = ResumeRequest::new("manifest-id");
    changed.run_id = Some("a".repeat(64));
    changed.on = Some("@other".to_owned());
    let pending = Rc::new(RefCell::new(PendingPlans {
        resume: Some(PendingPlan::Resume {
            request: {
                let mut request = ResumeRequest::new("manifest-id");
                request.on = Some("@work".to_owned());
                request.plan_only = false;
                request.plan_token = Some("must-not-spend".to_owned());
                request
            },
            selection,
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));
    let error = plans::take_resume_plan(&pending, &changed, &SelectionSnapshot::from_app(&app))
        .expect_err("changed narrowing must refuse the old plan");
    assert!(error.message.contains("fresh plan"), "{}", error.message);

    let mut changed_run = ResumeRequest::new("manifest-id");
    changed_run.run_id = Some("b".repeat(64));
    changed_run.on = Some("@work".to_owned());
    let pending = Rc::new(RefCell::new(PendingPlans {
        resume: Some(PendingPlan::Resume {
            request: {
                let mut request = ResumeRequest::new("manifest-id");
                request.run_id = Some("a".repeat(64));
                request.on = Some("@work".to_owned());
                request.plan_only = false;
                request.plan_token = Some("must-not-spend".to_owned());
                request
            },
            selection: SelectionSnapshot::from_app(&app),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));
    let error = plans::take_resume_plan(&pending, &changed_run, &SelectionSnapshot::from_app(&app))
        .expect_err("changed run must refuse the old plan");
    assert!(error.message.contains("fresh plan"), "{}", error.message);
}

#[test]
fn a_watch_confirmation_is_bound_to_its_private_identity_and_spec() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let control_id = WatchControlId::try_new("browser-watch-control").expect("valid control id");
    let mut planned = WatchStartRequest {
        control_id: control_id.clone(),
        spec: WatchSpec::Sync(SyncWatchSpec {
            profile: "code".to_owned(),
            on: Some("@all".to_owned()),
        }),
        plan_only: false,
        plan_token: Some("watch-plan".to_owned()),
        snapshot: None,
    };
    let pending = Rc::new(RefCell::new(PendingPlans {
        watch: Some(PendingPlan::Watch {
            request: planned.clone(),
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));
    planned.plan_only = true;
    planned.plan_token = None;
    let mut confirmed_selection = selection.clone();
    confirmed_selection.watch_control_id = Some(control_id.clone());
    let effective = plans::take_watch_plan(&pending, &planned, &confirmed_selection)
        .expect("matching watch plan")
        .expect("a confirmation token");
    assert_eq!(effective.plan_token.as_deref(), Some("watch-plan"));
    assert!(!effective.plan_only);

    let changed = PendingPlans {
        watch: Some(PendingPlan::Watch {
            request: WatchStartRequest {
                control_id,
                spec: WatchSpec::Sync(SyncWatchSpec {
                    profile: "code".to_owned(),
                    on: Some("@all".to_owned()),
                }),
                plan_only: false,
                plan_token: Some("must-not-spend".to_owned()),
                snapshot: None,
            },
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    };
    let pending = Rc::new(RefCell::new(changed));
    let mut changed_request = planned;
    changed_request.control_id =
        WatchControlId::try_new("different-watch-control").expect("valid changed control id");
    let error = plans::take_watch_plan(&pending, &changed_request, &selection)
        .expect_err("changed control identity must refuse the old plan");
    assert!(error.message.contains("fresh plan"), "{}", error.message);
}

#[test]
fn coordinated_gang_watch_plan_pins_run_through_browser_approval() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let control_id = WatchControlId::try_new("browser-watch-control").expect("valid control id");
    let run_id = RunId::parse("a".repeat(64)).expect("valid run id");
    let snapshot = GangWatchSnapshot {
        manifest_id: "study-42".to_owned(),
        run_id: Some(run_id.clone()),
        found_on: "work-1".to_owned(),
        members: vec![GangWatchMember {
            job_id: "sd-job".to_owned(),
            host: "work-1".to_owned(),
            rank: Some(0),
        }],
        policy: WatchPolicy::Kill,
        grace_secs: 30,
    };
    let requested_spec = GangWatchSpec {
        gang_id: "study-42".to_owned(),
        run_id: None,
        on: "@all".to_owned(),
        interval_secs: 2,
        grace_secs: 30,
    };
    let requested = WatchStartRequest {
        control_id,
        spec: WatchSpec::Gang(requested_spec.clone()),
        plan_only: true,
        plan_token: None,
        snapshot: None,
    };
    let canonical = WatchStartRequest {
        spec: WatchSpec::Gang(GangWatchSpec {
            run_id: Some(run_id.clone()),
            ..requested_spec
        }),
        snapshot: Some(snapshot),
        ..requested.clone()
    };
    let answer = BrowserAnswer::WatchStart {
        request: requested,
        result: Ok(WatchStartAnswer::Planned {
            plan_token: "watch-plan".to_owned(),
            expires_at: u64::MAX,
            summary: "start coordinated run".to_owned(),
            request: canonical,
        }),
    };
    let mut pending = PendingPlans::default();
    super::remember_watch_plan(&mut pending, &answer, &selection);
    let stored = pending.watch.expect("canonical approval was retained");
    let PendingPlan::Watch {
        request: stored, ..
    } = stored
    else {
        panic!("watch plan expected");
    };
    assert_eq!(
        stored.spec,
        WatchSpec::Gang(GangWatchSpec {
            gang_id: "study-42".to_owned(),
            run_id: Some(run_id.clone()),
            on: "@all".to_owned(),
            interval_secs: 2,
            grace_secs: 30,
        })
    );
    assert_eq!(
        stored
            .snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.run_id.clone()),
        Some(run_id)
    );

    let mut browser = App::new(Vec::new());
    absorb::absorb_browser_answer(&mut browser, &mut Freshness::default(), answer);
    let app::Overlay::Confirm { then, .. } = browser.overlay else {
        panic!("watch plan should request approval");
    };
    assert!(matches!(
        *then,
        Effect::WatchGangStart { run_id: Some(id), plan: false, .. }
            if id == "a".repeat(64)
    ));
}

#[test]
fn watch_confirmation_cannot_reuse_a_plan_for_another_run() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let control_id = WatchControlId::try_new("browser-watch-control").expect("valid control id");
    let selected = RunId::parse("a".repeat(64)).expect("valid run id");
    let changed = RunId::parse("b".repeat(64)).expect("valid run id");
    let request = |run_id| WatchStartRequest {
        control_id: control_id.clone(),
        spec: WatchSpec::Gang(GangWatchSpec {
            gang_id: "study-42".to_owned(),
            run_id: Some(run_id),
            on: "@all".to_owned(),
            interval_secs: 2,
            grace_secs: 30,
        }),
        plan_only: false,
        plan_token: Some("must-not-spend".to_owned()),
        snapshot: None,
    };
    let pending = Rc::new(RefCell::new(PendingPlans {
        watch: Some(PendingPlan::Watch {
            request: request(selected),
            selection: selection.clone(),
            expires_at: u64::MAX,
        }),
        ..PendingPlans::default()
    }));
    let error = super::take_watch_plan(&pending, &request(changed), &selection)
        .expect_err("changed run must refuse prior approval");
    assert!(error.message.contains("fresh plan"), "{}", error.message);
    assert!(pending.borrow().watch.is_none(), "stale plan was consumed");
}

#[test]
fn watch_status_rejects_other_run_and_stop_clears_run_identity() {
    let mut app = App::new(Vec::new());
    app.watch_operation = Some("watch-1".to_owned());
    app.watch_kind = Some(WatchKind::Gang);
    app.watch_gang_id = Some("study-42".to_owned());
    app.watch_run_id = Some("a".repeat(64));
    let other_run = RunId::parse("b".repeat(64)).expect("valid run id");
    let status = WatchStatus {
        operation_id: "watch-1".to_owned(),
        kind: WatchKind::Gang,
        lifecycle: WatchLifecycle::Running,
        lease_secs: Some(30),
        error: None,
        snapshot: Some(GangWatchSnapshot {
            manifest_id: "study-42".to_owned(),
            run_id: Some(other_run),
            found_on: "work-1".to_owned(),
            members: Vec::new(),
            policy: WatchPolicy::Kill,
            grace_secs: 30,
        }),
        events: Vec::new(),
        dropped_events: 0,
    };
    super::absorb_watch_status(&mut app, status);
    assert_eq!(app.watch_run_id.as_deref(), Some("a".repeat(64).as_str()));
    assert!(app.failure.is_some(), "cross-run status must be refused");

    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::WatchStop(Ok(WatchStopped {
            operation_id: "watch-1".to_owned(),
            lifecycle: WatchLifecycle::Cancelled,
            detached: false,
            summary: "watch stopped".to_owned(),
        })),
    );
    assert!(app.watch_run_id.is_none(), "stop clears the run selector");
}

#[test]
fn a_failed_action_for_a_selection_left_behind_is_not_reported() {
    let mut initial = App::new(Vec::new());
    initial.view = View::Jobs;
    let app = Rc::new(RefCell::new(initial));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
        .expect("the cancel starts");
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
    app.borrow_mut().view = View::Fleet;

    runtime.finish(
        &ticket,
        BrowserAnswer::Cancel {
            result: Err(OpsError::transport("the host refused the cancel", false)),
        },
    );

    let app = app.borrow();
    assert!(
        !app.status.contains("the host refused the cancel"),
        "{}",
        app.status
    );
    assert!(!app.busy);
}
