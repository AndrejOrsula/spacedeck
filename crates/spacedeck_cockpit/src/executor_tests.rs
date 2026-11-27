//! Host-runnable tests of the request book, plan spending and answer absorption.

use crate::execute::BrowserAnswer;
use crate::executor::{EffectExecutor, RefreshMode};
use crate::frame::EinkThrottle;
use crate::plans::{PendingPlan, PendingPlans};
use crate::requests::{
    RequestBook, RequestKindInfo, RequestSlot, RequestTicket, SelectionSnapshot,
};
use crate::{absorb, execute, plans, requests};
use spacedeck::run::RunId;
use spacedeck::session::Backend;
use spacedeck::telemetry::HostSample;
use spacedeck_tui::adapter::Freshness;
use spacedeck_tui::app::{
    ConfirmationMeta, Face, Input, InputKind, Overlay, RequestKind, RunField,
};
use spacedeck_tui::ops::{
    CancelRequest, CannedOps, Counted, GangWatchMember, GangWatchSnapshot, GangWatchSpec,
    HistoryRow, OpsError, ResumeRequest, RunAnswer, SubmitRequest, SyncRequest, SyncRow,
    SyncWatchSpec, Trends, WakeRequest, WatchControlId, WatchKind, WatchLifecycle, WatchPolicy,
    WatchSpec, WatchStartAnswer, WatchStartRequest, WatchStatus, WatchStopped,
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

fn begin_private_run() -> (Rc<RefCell<App>>, EffectExecutor, RequestTicket) {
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
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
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
    (app, runtime, ticket)
}

fn stale_run_answer() -> BrowserAnswer {
    BrowserAnswer::Run {
        result: Err(OpsError::transport("stale completion", false)),
        outcomes: Vec::new(),
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: None,
        env: vec!["TOKEN=old".to_owned()],
    }
}

#[test]
fn stale_completed_run_keeps_a_newer_private_form_edit() {
    let (app, runtime, ticket) = self::begin_private_run();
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
    let (app, runtime, ticket) = self::begin_private_run();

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

    runtime.finish(&ticket, self::stale_run_answer());

    assert_eq!(app.borrow().run_env, "TOKEN=old");
    let replay = app.borrow_mut().on_key(Key::Char('!'));
    match replay {
        Effect::Run { env, .. } => assert!(env.is_empty(), "stale replay: {env:?}"),
        effect => panic!("expected replay effect, got {effect:?}"),
    }
}

#[test]
fn stale_completed_run_clears_unchanged_private_form_after_navigation() {
    let (app, runtime, ticket) = self::begin_private_run();

    app.borrow_mut().view = View::Jobs;
    runtime.book.borrow_mut().observe(&app.borrow());
    runtime.finish(&ticket, self::stale_run_answer());

    let mut app = app.borrow_mut();
    assert_eq!(app.view, View::Jobs);
    assert!(
        app.failure.is_none(),
        "the old run must leave Jobs undisturbed"
    );
    app.view = View::Run;
    match app.on_key(Key::Char('!')) {
        Effect::Run { env, .. } => assert!(env.is_empty(), "replay must drop the old environment"),
        effect => panic!("expected replay effect, got {effect:?}"),
    }
    assert!(
        app.run_env.is_empty(),
        "the Run form must drop the old environment"
    );
}

#[test]
fn stale_completed_run_keeps_an_unrelated_command_edit() {
    let (app, runtime, ticket) = self::begin_private_run();

    app.borrow_mut().input = Some(Input {
        kind: InputKind::Run(RunField::Command),
        buffer: "new command".to_owned(),
    });
    runtime.book.borrow_mut().observe(&app.borrow());
    runtime.finish(&ticket, self::stale_run_answer());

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
    assert_inline_manifest_sent_verbatim();
}

/// Asserts that inline manifest text is sent exactly as typed.
pub(crate) fn assert_inline_manifest_sent_verbatim() {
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

#[test]
fn effect_capability_table_assigns_read_slots() {
    let cases = [
        (Effect::RefreshFleet, RequestSlot::Fleet),
        (Effect::RefreshJobs, RequestSlot::Jobs),
        (Effect::FetchLogs, RequestSlot::Logs),
        (Effect::RefreshSessions, RequestSlot::Sessions),
        (
            Effect::HostDetail {
                host: "edge".to_owned(),
            },
            RequestSlot::HostDetail,
        ),
        (
            Effect::JobDetail {
                job: "sd-job".to_owned(),
            },
            RequestSlot::JobDetail,
        ),
        (
            Effect::Peek {
                host: "edge".to_owned(),
                session: "main".to_owned(),
                backend: Backend::Tmux,
            },
            RequestSlot::Peek,
        ),
        (Effect::History, RequestSlot::History),
        (Effect::Plans, RequestSlot::Plans),
        (
            Effect::Ping {
                host: "edge".to_owned(),
            },
            RequestSlot::Ping,
        ),
        (Effect::FreeSlots, RequestSlot::FreeSlots),
        (Effect::IdleGpus, RequestSlot::IdleGpus),
        (Effect::Ledger, RequestSlot::Ledger),
        (Effect::Checks, RequestSlot::Checks),
        (
            Effect::Sync {
                profile: "code".to_owned(),
                on: None,
                plan: true,
            },
            RequestSlot::Preview,
        ),
        (
            Effect::Submit {
                manifest: "manifest.toml".to_owned(),
                token: "once".to_owned(),
                on: None,
                plan: true,
            },
            RequestSlot::Preview,
        ),
        (
            Effect::WatchStart {
                profile: "code".to_owned(),
                on: None,
                plan: true,
            },
            RequestSlot::Preview,
        ),
        (
            Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: None,
                on: "@all".to_owned(),
                plan: true,
            },
            RequestSlot::Preview,
        ),
        (
            Effect::RevokePlan {
                token: "plan".to_owned(),
            },
            RequestSlot::RevokePlan,
        ),
    ];
    for (effect, slot) in cases {
        assert_eq!(
            requests::request_kind(&effect),
            RequestKindInfo {
                slot,
                access: RequestAccess::ReadOnly,
            },
            "{effect:?}"
        );
    }
}

#[test]
fn stale_answer_fenced_only_by_shared_selection_is_rejected() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Fleet;
    initial.absorb_fleet(vec![
        HostSample {
            host: "host-a".to_owned(),
            ..HostSample::default()
        },
        HostSample {
            host: "host-b".to_owned(),
            ..HostSample::default()
        },
    ]);
    let app = Rc::new(RefCell::new(initial));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::History, RequestAccess::ReadOnly)
        .expect("history starts");
    let shared = app.borrow_mut().begin_request(
        requests::shared_request_kind(RequestSlot::History),
        RequestAccess::ReadOnly,
    );
    assert!(
        runtime
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
    );
    ticket.shared = Some(shared);

    runtime.key(Key::Down);
    assert_eq!(app.borrow().host_cursor, 1);

    runtime.finish(
        &ticket,
        BrowserAnswer::History(Ok(Counted::complete(vec![HistoryRow {
            at: "2026-11-19T00:00:00Z".to_owned(),
            action: "run".to_owned(),
            on: "@all".to_owned(),
            argv: Vec::new(),
            plan_only: false,
        }]))),
    );

    let app = app.borrow();
    assert!(app.history.is_empty());
    assert!(!app.status.contains("history"), "{}", app.status);
    assert!(!app.busy);
}

#[test]
fn successful_answer_keeps_source_and_does_not_mark_token_refused() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Fleet;
    let app = Rc::new(RefCell::new(initial));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), RequestSlot::Fleet, RequestAccess::ReadOnly)
        .expect("fleet read starts");
    let shared = app.borrow_mut().begin_request(
        requests::shared_request_kind(RequestSlot::Fleet),
        RequestAccess::ReadOnly,
    );
    assert!(
        runtime
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
    );
    ticket.shared = Some(shared);

    runtime.finish(
        &ticket,
        BrowserAnswer::Fleet(Ok(Vec::new()), Trends::default()),
    );

    assert!(runtime.ops.borrow().is_some());
    let app = app.borrow();
    assert!(app.failure.is_none(), "{:?}", app.failure);
    assert_eq!(app.status, "0 host(s), 0 unreachable");
}

#[test]
fn runtime_configuration_records_unsaved_token_only_when_non_empty_and_unsaved() {
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));

    super::configure_runtime(
        &runtime,
        true,
        "old-saved".to_owned(),
        "typed-token",
        "http://127.0.0.1:9",
    );
    assert_eq!(
        runtime.unsaved_token.borrow().as_deref(),
        Some("typed-token")
    );
    assert_eq!(runtime.saved_token.borrow().as_str(), "old-saved");
    assert_eq!(runtime.base.borrow().as_str(), "http://127.0.0.1:9");

    let saved_runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
    super::configure_runtime(
        &saved_runtime,
        false,
        "saved-token".to_owned(),
        "saved-token",
        "http://127.0.0.1:9",
    );
    assert!(saved_runtime.unsaved_token.borrow().is_none());
    assert_eq!(saved_runtime.saved_token.borrow().as_str(), "saved-token");
    assert_eq!(saved_runtime.base.borrow().as_str(), "http://127.0.0.1:9");

    let empty_unsaved_runtime = EffectExecutor::new(app, Rc::new(RefCell::new(None)));
    super::configure_runtime(
        &empty_unsaved_runtime,
        true,
        String::new(),
        "",
        "http://127.0.0.1:9",
    );
    assert!(empty_unsaved_runtime.unsaved_token.borrow().is_none());
    assert_eq!(
        empty_unsaved_runtime.base.borrow().as_str(),
        "http://127.0.0.1:9"
    );
}

#[cfg(not(target_arch = "wasm32"))]
mod host_coverage {
    use crate::execute::{BrowserAnswer, EffectContext};
    use crate::executor::{EffectExecutor, RefreshMode};
    use crate::plans::{PendingPlan, PendingPlans};
    use crate::requests::{RequestSlot, SelectionFlags, SelectionSnapshot};
    use crate::{
        MAX_QUEUED_REVOKES, REVOKE_QUEUE_DROPPED, TOKEN_REFUSED_SAVED, TOKEN_REFUSED_UNSAVED,
        absorb, execute, plans, requests,
    };
    use futures::executor::block_on;
    use spacedeck::contract::Summary;
    use spacedeck::env::SecretEnvironment;
    use spacedeck::run::RunId;
    use spacedeck::session::Backend;
    use spacedeck::telemetry::HostSample;
    use spacedeck_tui::adapter::Freshness;
    use spacedeck_tui::app::{Face, Overlay, RequestKind};
    use spacedeck_tui::ops::{
        AlreadySubmitted, CancelAnswer, CancelRequest, CancelSummary, Cancelled, CannedOps,
        CapacityRow, CheckRow, Counted, GangWatchSnapshot, GangWatchSpec, Gated, HistoryRow,
        JobDetail, JobListing, JobRow, LedgerRow, Listing, LogChunk, ManifestInput, OpsError,
        OpsFuture, Plan, PlanRow, ResumeAnswer, ResumePreview, ResumeRequest, RunAnswer,
        SessionListing, SessionRow, SubmitAnswer, SubmitRequest, SyncAnswer, SyncRequest, SyncRow,
        SyncSummary, SyncWatchSpec, Trends, WakeAnswer, WakeRequest, WatchControlId,
        WatchControlRequest, WatchEvent, WatchHeartbeat, WatchKind, WatchLifecycle, WatchPolicy,
        WatchSpec, WatchStartAnswer, WatchStartRequest, WatchStarted, WatchStatus, WatchStopped,
        Woken,
    };
    use spacedeck_tui::{
        App, Effect, ExecTarget, FleetOps, Key, Placement, RequestAccess, View, app,
    };
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::rc::Rc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct HostTestOps {
        canned: CannedOps,
        fail_confirm_env: AtomicBool,
        fail_heartbeat: AtomicBool,
        fail_watch_status: AtomicBool,
        sync_plan: AtomicBool,
        submit_plan: AtomicBool,
        resume_plan: AtomicBool,
    }

    impl Default for HostTestOps {
        fn default() -> Self {
            Self {
                canned: CannedOps::default(),
                fail_confirm_env: AtomicBool::new(false),
                fail_heartbeat: AtomicBool::new(false),
                fail_watch_status: AtomicBool::new(false),
                sync_plan: AtomicBool::new(false),
                submit_plan: AtomicBool::new(false),
                resume_plan: AtomicBool::new(false),
            }
        }
    }

    impl FleetOps for HostTestOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        forward_to_canned!(logs);

        fn sync_profiles(&self) -> Vec<SyncRow> {
            self.canned.sync_profiles()
        }

        forward_to_canned!(run);

        fn run_with_explicit_environment<'a>(
            &'a self,
            _host_set: &'a str,
            _command: &'a [String],
            _cwd: Option<&'a str>,
            _env: &'a SecretEnvironment,
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            Box::pin(async { Ok(RunAnswer::Rows(Vec::new())) })
        }

        fn confirm_run_with_explicit_environment<'a>(
            &'a self,
            _host_set: &'a str,
            _command: &'a [String],
            _cwd: Option<&'a str>,
            _env: &'a SecretEnvironment,
            _plan_token: &'a str,
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            let fail = self.fail_confirm_env.load(Ordering::Relaxed);
            Box::pin(async move {
                if fail {
                    Err(OpsError::refused("confirm env failed"))
                } else {
                    Ok(RunAnswer::Rows(Vec::new()))
                }
            })
        }

        forward_to_canned!(cancel);

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn wake<'a>(
            &'a self,
            request: &'a WakeRequest,
        ) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
            self.canned.wake(request)
        }

        fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            answered(format!("{host}: pong"))
        }

        fn free_slots(&self) -> OpsFuture<'_, Result<BTreeMap<String, CapacityRow>, OpsError>> {
            Box::pin(async { Ok(BTreeMap::new()) })
        }

        fn idle_gpus(&self) -> OpsFuture<'_, Result<BTreeMap<String, usize>, OpsError>> {
            Box::pin(async { Ok(BTreeMap::new()) })
        }

        fn host_detail<'a>(
            &'a self,
            _host: &'a str,
        ) -> OpsFuture<'a, Result<Vec<(String, String)>, OpsError>> {
            Box::pin(async { Ok(vec![("jobs".to_owned(), "ok".to_owned())]) })
        }

        fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, OpsError>> {
            let id = job.to_owned();
            Box::pin(async move {
                Ok(JobDetail {
                    id,
                    host: "edge".to_owned(),
                    status: "running".to_owned(),
                    ..JobDetail::default()
                })
            })
        }

        fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, OpsError>> {
            Box::pin(async { Ok(Listing::complete(Vec::new())) })
        }

        fn peek_for_backend<'a>(
            &'a self,
            _host: &'a str,
            _session: &'a str,
            _backend: Backend,
        ) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async { Ok("pane line".to_owned()) })
        }

        fn history(&self) -> OpsFuture<'_, Result<Counted<HistoryRow>, OpsError>> {
            Box::pin(async { Ok(Counted::complete(Vec::new())) })
        }

        fn ledger(&self) -> OpsFuture<'_, Result<Counted<LedgerRow>, OpsError>> {
            Box::pin(async { Ok(Counted::complete(Vec::new())) })
        }

        fn checks(&self) -> OpsFuture<'_, Result<Vec<CheckRow>, OpsError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, OpsError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            answered(format!("revoked {token}"))
        }

        fn sync<'a>(
            &'a self,
            request: &'a SyncRequest,
        ) -> OpsFuture<'a, Result<Gated<SyncAnswer, SyncRequest>, OpsError>> {
            let request = request.clone();
            let as_plan = self.sync_plan.load(Ordering::Relaxed) && request.plan_only;
            Box::pin(async move {
                if as_plan {
                    Ok(Gated::Plan(make_plan("sync-tok", None, request)))
                } else {
                    Ok(Gated::Completed(SyncAnswer {
                        schema: "1".to_owned(),
                        ok: true,
                        profile: request.profile,
                        direction: "push".to_owned(),
                        hosts: vec!["edge".to_owned()],
                        results: Vec::new(),
                        summary: SyncSummary {
                            total: 1,
                            ok: 1,
                            failed: 0,
                        },
                    }))
                }
            })
        }

        fn submit<'a>(
            &'a self,
            request: &'a SubmitRequest,
        ) -> OpsFuture<'a, Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>> {
            let request = request.clone();
            let as_plan = self.submit_plan.load(Ordering::Relaxed) && request.plan_only;
            Box::pin(async move {
                if as_plan {
                    let mut planned = request;
                    planned.run_id = Some("a".repeat(64));
                    Ok(Gated::Plan(make_plan(
                        "submit-tok",
                        planned.run_id.clone(),
                        planned,
                    )))
                } else {
                    Ok(Gated::Completed(SubmitAnswer::Already(AlreadySubmitted {
                        schema: "1".to_owned(),
                        ok: true,
                        idempotent: true,
                        manifest_id: "m1".to_owned(),
                        run_id: request.run_id,
                        note: "ok".to_owned(),
                    })))
                }
            })
        }

        fn resume<'a>(
            &'a self,
            request: &'a ResumeRequest,
        ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
            let request = request.clone();
            let as_plan = self.resume_plan.load(Ordering::Relaxed) && request.plan_only;
            Box::pin(async move {
                if as_plan {
                    let mut planned = request;
                    planned.run_id = Some("a".repeat(64));
                    Ok(Gated::Plan(make_plan(
                        "resume-tok",
                        planned.run_id.clone(),
                        planned,
                    )))
                } else {
                    Ok(Gated::Completed(ResumeAnswer::Preview(ResumePreview {
                        schema: "1".to_owned(),
                        ok: true,
                        manifest_id: request.manifest_id,
                        run_id: request.run_id,
                        found_on: "edge".to_owned(),
                        total: 1,
                        already_placed: 1,
                        remaining: 0,
                        placed_now: 0,
                        unread_excluded: Vec::new(),
                        liveness_errors: Vec::new(),
                    })))
                }
            })
        }

        fn watch_heartbeat<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchHeartbeat, OpsError>> {
            let op = request.operation_id.clone();
            let fail = self.fail_heartbeat.load(Ordering::Relaxed);
            Box::pin(async move {
                if fail {
                    Err(OpsError::refused("heartbeat refused"))
                } else {
                    Ok(WatchHeartbeat {
                        operation_id: op,
                        lifecycle: WatchLifecycle::Running,
                        lease_secs: 25,
                    })
                }
            })
        }

        fn watch_status<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchStatus, OpsError>> {
            let op = request.operation_id.clone();
            let fail = self.fail_watch_status.load(Ordering::Relaxed);
            Box::pin(async move {
                if fail {
                    Err(OpsError::transport("status unavailable", true))
                } else {
                    Ok(WatchStatus {
                        operation_id: op,
                        kind: WatchKind::Sync,
                        lifecycle: WatchLifecycle::Running,
                        lease_secs: Some(25),
                        error: None,
                        snapshot: None,
                        events: Vec::new(),
                        dropped_events: 0,
                    })
                }
            })
        }

        fn watch_stop<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchStopped, OpsError>> {
            let op = request.operation_id.clone();
            Box::pin(async move {
                Ok(WatchStopped {
                    operation_id: op,
                    lifecycle: WatchLifecycle::Cancelled,
                    detached: false,
                    summary: "stopped".to_owned(),
                })
            })
        }
    }

    /// A future that answers `text` at once.
    fn answered<'a>(text: String) -> OpsFuture<'a, Result<String, OpsError>> {
        Box::pin(async move { Ok(text) })
    }

    pub(super) fn make_plan<R>(token: &str, run_id: Option<String>, request: R) -> Plan<R> {
        Plan {
            token: token.to_owned(),
            expires_at: u64::MAX,
            action: "action".to_owned(),
            summary: "summary".to_owned(),
            hosts: vec!["edge".to_owned()],
            next_step: "confirm".to_owned(),
            jobs: None,
            run_id,
            request,
        }
    }

    fn test_context(app: &App) -> EffectContext {
        EffectContext {
            all: app.jobs_all,
            log_job: app.log_job.clone(),
            log_offset: app.log_offset,
            log_stderr: app.log_stderr,
            submit_drain: app.submit_drain,
            pending: Rc::new(RefCell::new(PendingPlans::default())),
            selection: SelectionSnapshot::from_app(app),
        }
    }

    #[test]
    fn absorb_watch_status_validates_kind_and_formats_sync_events() {
        let mut app = App::new(Vec::new());
        app.watch_operation = Some("op-1".to_owned());
        app.watch_kind = Some(WatchKind::Sync);
        app.watch_gang_id = Some("study".to_owned());

        let wrong_op = WatchStatus {
            operation_id: "other".to_owned(),
            kind: WatchKind::Sync,
            lifecycle: WatchLifecycle::Running,
            lease_secs: Some(10),
            error: None,
            snapshot: None,
            events: Vec::new(),
            dropped_events: 0,
        };
        absorb::absorb_watch_status(&mut app, wrong_op);
        assert!(app.watch_lifecycle.is_none());

        let wrong_kind = WatchStatus {
            operation_id: "op-1".to_owned(),
            kind: WatchKind::Gang,
            lifecycle: WatchLifecycle::Running,
            lease_secs: None,
            error: None,
            snapshot: None,
            events: Vec::new(),
            dropped_events: 0,
        };
        absorb::absorb_watch_status(&mut app, wrong_kind);
        assert!(
            app.failure
                .take()
                .is_some_and(|f| f.contains("operation kind"))
        );

        let sync_empty = WatchStatus {
            operation_id: "op-1".to_owned(),
            kind: WatchKind::Sync,
            lifecycle: WatchLifecycle::Running,
            lease_secs: Some(15),
            error: None,
            snapshot: None,
            events: vec![WatchEvent {
                sequence: 1,
                kind: "tick".to_owned(),
                text: String::new(),
                truncated: false,
                worker_exit: None,
                survivor_cancellation: None,
            }],
            dropped_events: 1,
        };
        absorb::absorb_watch_status(&mut app, sync_empty);
        assert_eq!(app.watch_dropped_events, 1);
        assert_eq!(app.status, "watch running");
        assert_eq!(
            app.sync_state.get("study").map(String::as_str),
            Some("running")
        );
    }

    #[test]
    fn absorb_watch_status_validates_gang_snapshot_and_formats_event_text() {
        let run_id = RunId::parse("a".repeat(64)).unwrap();
        let mut gang_app = App::new(Vec::new());
        gang_app.watch_operation = Some("op-2".to_owned());
        gang_app.watch_gang_id = Some("study".to_owned());
        gang_app.watch_run_id = Some(run_id.as_str().to_owned());
        let no_snap = WatchStatus {
            operation_id: "op-2".to_owned(),
            kind: WatchKind::Gang,
            lifecycle: WatchLifecycle::Running,
            lease_secs: None,
            error: None,
            snapshot: None,
            events: Vec::new(),
            dropped_events: 0,
        };
        absorb::absorb_watch_status(&mut gang_app, no_snap);
        assert!(
            gang_app
                .failure
                .take()
                .is_some_and(|f| f.contains("coordinated run"))
        );

        let gang_ok = WatchStatus {
            operation_id: "op-2".to_owned(),
            kind: WatchKind::Gang,
            lifecycle: WatchLifecycle::Running,
            lease_secs: Some(20),
            error: None,
            snapshot: Some(GangWatchSnapshot {
                manifest_id: "study".to_owned(),
                run_id: Some(run_id.clone()),
                found_on: "edge".to_owned(),
                members: Vec::new(),
                policy: WatchPolicy::Kill,
                grace_secs: 30,
            }),
            events: vec![WatchEvent {
                sequence: 2,
                kind: "rank".to_owned(),
                text: "rank 0 ok".to_owned(),
                truncated: false,
                worker_exit: None,
                survivor_cancellation: None,
            }],
            dropped_events: 0,
        };
        absorb::absorb_watch_status(&mut gang_app, gang_ok);
        assert!(gang_app.status.contains("rank 0 ok"));
        assert!(gang_app.status.contains(run_id.as_str()));
        assert_eq!(
            gang_app.sync_state.get("study").map(String::as_str),
            Some("running")
        );
    }

    #[test]
    fn absorb_view_and_profile_answers_update_state_and_freshness() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.log_job = Some("job-1".to_owned());

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Fleet(
                Ok(vec![HostSample {
                    host: "h1".to_owned(),
                    reachable: false,
                    ..HostSample::default()
                }]),
                Trends::default(),
            ),
        );
        assert_eq!(app.status, "1 host(s), 1 unreachable");
        assert!(!app.load_errors.contains_key(&View::Fleet));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Logs {
                job: "other-job".to_owned(),
                result: Ok(LogChunk {
                    next_offset: 5,
                    text: "ignored".to_owned(),
                    generation: 0,
                }),
            },
        );
        assert!(app.log_text.is_empty());

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Logs {
                job: "job-1".to_owned(),
                result: Ok(LogChunk {
                    next_offset: 5,
                    text: "hello".to_owned(),
                    generation: 0,
                }),
            },
        );
        assert_eq!(app.log_offset, 5);
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Logs {
                job: "job-1".to_owned(),
                result: Err(OpsError::transport("log err", true)),
            },
        );
        assert!(
            app.failure
                .as_deref()
                .is_some_and(|f| f.contains("log err"))
        );

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Sessions(Ok(SessionListing {
                listing: Listing::complete(Vec::new()),
                unreachable_hosts: Vec::new(),
            })),
        );
        assert!(!app.load_errors.contains_key(&View::Sessions));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Sessions(Err(OpsError::transport("sess err", false))),
        );
        assert!(app.load_errors.contains_key(&View::Sessions));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Profiles(Err(OpsError::transport("prof err", false))),
        );
        assert!(app.load_errors.contains_key(&View::Sync));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Profiles(Ok(vec![SyncRow {
                name: "code".to_owned(),
                direction: "push".to_owned(),
                host_set: "@all".to_owned(),
            }])),
        );
        assert!(!app.load_errors.contains_key(&View::Sync));
        assert_eq!(app.profiles.len(), 1);
    }

    #[test]
    fn absorb_jobs_answer_updates_unreachable_count_and_load_errors() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Jobs(Ok(JobListing {
                listing: Listing {
                    rows: Vec::new(),
                    unreachable: 1,
                },
                unreachable_hosts: Vec::new(),
                retention_warnings: Vec::new(),
            })),
        );
        assert_eq!(app.jobs_unreachable, 1);
        assert!(!app.load_errors.contains_key(&View::Jobs));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Jobs(Err(OpsError::transport("jobs err", true))),
        );
        assert!(app.load_errors.contains_key(&View::Jobs));
    }

    #[test]
    fn absorb_detail_and_query_answers_handle_ok_and_error() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Peek {
                host: "edge".to_owned(),
                session: "main".to_owned(),
                backend: Backend::Tmux,
                result: Ok("line1".to_owned()),
            },
        );
        assert!(matches!(app.overlay, Overlay::Detail { .. }));
        assert!(app.last_peek.is_some());
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Peek {
                host: "edge".to_owned(),
                session: "main".to_owned(),
                backend: Backend::Tmux,
                result: Err(OpsError::refused("peek fail")),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("peek fail"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Ping(Ok("edge ok".to_owned())),
        );
        assert_eq!(app.status, "edge ok");
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Ping(Err(OpsError::refused("ping fail"))),
        );
        assert_eq!(app.failure.as_deref(), Some("ping fail"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::HostDetail {
                host: "edge".to_owned(),
                result: Err(OpsError::refused("hd fail")),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("hd fail"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::JobDetail(Ok(JobDetail {
                id: "j1".to_owned(),
                host: "edge".to_owned(),
                status: "running".to_owned(),
                ..JobDetail::default()
            })),
        );
        assert!(matches!(app.overlay, Overlay::Detail { .. }));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::JobDetail(Err(OpsError::refused("jd fail"))),
        );
        assert_eq!(app.failure.as_deref(), Some("jd fail"));

        let mut slots = BTreeMap::new();
        slots.insert(
            "edge".to_owned(),
            CapacityRow {
                free: 3,
                capacity_policy: None,
            },
        );
        absorb::absorb_browser_answer(&mut app, &mut fresh, BrowserAnswer::FreeSlots(Ok(slots)));
        assert_eq!(app.status, "3 slot(s) free across the fleet");
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::FreeSlots(Err(OpsError::refused("fs fail"))),
        );
        assert_eq!(app.failure.as_deref(), Some("fs fail"));
    }

    #[test]
    fn absorb_catalog_and_checks_answers_handle_counts_and_errors() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::IdleGpus(Ok(BTreeMap::from([("edge".to_owned(), 0)]))),
        );
        assert_eq!(app.status, "no card was idle for the whole window");
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::IdleGpus(Ok(BTreeMap::from([("edge".to_owned(), 2)]))),
        );
        assert_eq!(app.status, "2 idle card(s)");
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::IdleGpus(Err(OpsError::refused("gpu err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("gpu err"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Ledger(Ok(Counted::complete(vec![LedgerRow {
                key: "m".to_owned(),
                jobs: 1,
                slot_hours: 1.0,
            }]))),
        );
        assert_eq!(app.ledger.len(), 1);
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Ledger(Err(OpsError::refused("led err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("led err"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Checks(Ok(vec![CheckRow {
                name: "ssh".to_owned(),
                verdict: "ok".to_owned(),
                detail: String::new(),
            }])),
        );
        assert_eq!(app.status, "every check passed");
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Checks(Ok(vec![CheckRow {
                name: "ssh".to_owned(),
                verdict: "fail".to_owned(),
                detail: "down".to_owned(),
            }])),
        );
        assert_eq!(app.status, "1 check(s) want attention");
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Checks(Err(OpsError::refused("chk err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("chk err"));
    }

    #[test]
    fn absorb_history_and_plan_answers_handle_ok_and_error() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::History(Ok(Counted::complete(Vec::new()))),
        );
        assert!(app.status.contains("history"));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::History(Err(OpsError::refused("hist err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("hist err"));

        let row = PlanRow {
            token: "p1".to_owned(),
            action: "wake".to_owned(),
            summary: "wake".to_owned(),
            expires_in: 10,
        };
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Plans(Ok(vec![row.clone()])),
        );
        assert_eq!(app.config_plans.len(), 1);
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Plans(Err(OpsError::refused("plans err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("plans err"));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::RevokePlan {
                result: Ok("revoked".to_owned()),
                plans: Ok(Vec::new()),
            },
        );
        assert_eq!(app.status, "revoked");
        assert!(app.config_plans.is_empty());
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::RevokePlan {
                result: Err(OpsError::refused("rev err")),
                plans: Ok(vec![row]),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("rev err"));
        assert_eq!(app.config_plans.len(), 1);
    }

    #[test]
    fn absorb_run_cancel_and_wake_answers_install_confirmations_and_complete() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Run {
                result: Ok(RunAnswer::NeedsConfirmation {
                    token: "rt".to_owned(),
                    expires_at: 99,
                    summary: "run cmd".to_owned(),
                }),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        );
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Cancel {
                result: Ok(Gated::Plan(make_plan("ct", None, CancelRequest::new("j1")))),
            },
        );
        assert!(matches!(
            app.pending_plan,
            Some(spacedeck_tui::PendingPlan::Cancel(_))
        ));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Cancel {
                result: Ok(Gated::Completed(Cancelled {
                    schema: "1".to_owned(),
                    ok: true,
                    cancelled: Vec::new(),
                    summary: CancelSummary {
                        total: 0,
                        not_stopped: 0,
                    },
                    unreachable: Vec::new(),
                })),
            },
        );
        assert!(app.pending_plan.is_none());

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Wake {
                result: Ok(Gated::Plan(make_plan("wt", None, WakeRequest::new("edge")))),
            },
        );
        assert!(matches!(
            app.pending_plan,
            Some(spacedeck_tui::PendingPlan::Wake(_))
        ));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Wake {
                result: Ok(Gated::Completed(Woken {
                    schema: "1".to_owned(),
                    ok: true,
                    sent: Vec::new(),
                    relayed: Vec::new(),
                    summary: Summary::default(),
                })),
            },
        );
        assert!(app.pending_plan.is_none());
    }

    #[test]
    fn absorb_sync_answers_install_confirmation_and_complete() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Sync {
                request: SyncRequest::new("code"),
                result: Ok(Gated::Plan(make_plan("st", None, SyncRequest::new("code")))),
            },
        );
        assert!(matches!(
            app.pending_plan,
            Some(spacedeck_tui::PendingPlan::Sync(_))
        ));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Sync {
                request: SyncRequest::new("code"),
                result: Ok(Gated::Completed(SyncAnswer {
                    schema: "1".to_owned(),
                    ok: true,
                    profile: "code".to_owned(),
                    direction: "push".to_owned(),
                    hosts: Vec::new(),
                    results: Vec::new(),
                    summary: SyncSummary {
                        total: 0,
                        ok: 0,
                        failed: 0,
                    },
                })),
            },
        );
        assert!(app.pending_plan.is_none());
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Sync {
                request: SyncRequest::new("code"),
                result: Err(OpsError::refused("sync err")),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("sync err"));
    }

    #[test]
    fn absorb_submit_and_resume_answers_cover_plan_and_error() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let run_id = Some("a".repeat(64));

        let mut submit_req = SubmitRequest::text("[job]\n", "tok");
        submit_req.run_id.clone_from(&run_id);
        app.overlay = Overlay::Submit;
        app.submit_text_mode = true;
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Submit {
                request: submit_req.clone(),
                result: Ok(Gated::Plan(make_plan(
                    "sub-t",
                    run_id.clone(),
                    submit_req.clone(),
                ))),
            },
        );
        assert_eq!(
            app.status,
            "plan ready; press enter to approve the submission"
        );
        app.overlay = Overlay::None;
        app.submit_text_mode = false;
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Submit {
                request: submit_req.clone(),
                result: Ok(Gated::Plan(make_plan("sub-t2", run_id.clone(), submit_req))),
            },
        );
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));

        let mut resume_req = ResumeRequest::new("m1");
        resume_req.run_id.clone_from(&run_id);
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Resume {
                result: Ok(Gated::Plan(make_plan("res-t", run_id, resume_req))),
            },
        );
        assert!(matches!(
            app.pending_plan,
            Some(spacedeck_tui::PendingPlan::Resume(_))
        ));
    }

    #[test]
    fn absorb_watch_start_answers_cover_sync_and_gang_plans() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let control = WatchControlId::try_new("browser-watch-control").unwrap();
        let sync_req = WatchStartRequest {
            control_id: control.clone(),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: None,
            snapshot: None,
        };
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchStartUnavailable(OpsError::unsupported("no id")),
        );
        assert!(
            app.failure
                .as_deref()
                .is_some_and(|failure| failure.contains("no id"))
        );

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchStart {
                request: sync_req,
                result: Ok(WatchStartAnswer::Started(WatchStarted {
                    operation_id: "w-1".to_owned(),
                    kind: WatchKind::Sync,
                    lifecycle: WatchLifecycle::Running,
                    summary: "watching".to_owned(),
                    snapshot: None,
                    lease_secs: 30,
                })),
            },
        );
        assert_eq!(app.watch_operation.as_deref(), Some("w-1"));

        let gang_req = WatchStartRequest {
            control_id: control,
            spec: WatchSpec::Gang(GangWatchSpec {
                gang_id: "g".to_owned(),
                run_id: Some(RunId::parse("a".repeat(64)).unwrap()),
                on: "@all".to_owned(),
                interval_secs: 2,
                grace_secs: 30,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: None,
        };
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchStart {
                request: gang_req.clone(),
                result: Ok(WatchStartAnswer::Planned {
                    plan_token: "gp".to_owned(),
                    expires_at: 99,
                    summary: "gang".to_owned(),
                    request: gang_req,
                }),
            },
        );
        assert!(
            app.failure
                .as_deref()
                .is_some_and(|f| f.contains("omitted"))
        );
    }

    #[test]
    fn absorb_watch_heartbeat_status_and_stop_answers() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.watch_operation = Some("w-1".to_owned());

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchHeartbeat(Ok(WatchHeartbeat {
                operation_id: "other".to_owned(),
                lifecycle: WatchLifecycle::Running,
                lease_secs: 10,
            })),
        );
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchHeartbeat(Ok(WatchHeartbeat {
                operation_id: "w-1".to_owned(),
                lifecycle: WatchLifecycle::Running,
                lease_secs: 20,
            })),
        );
        assert!(app.status.contains("20s lease"));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchHeartbeat(Err(OpsError::refused("hb err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("hb err"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchStatus(Err(OpsError::refused("ws err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("ws err"));
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchStop(Err(OpsError::refused("stop err"))),
        );
        assert_eq!(app.failure.as_deref(), Some("stop err"));
    }

    #[test]
    fn execute_effect_dispatches_view_and_detail_routes() {
        let mut app = App::new(Vec::new());
        app.log_job = Some("job-1".to_owned());
        let ops = Rc::new(HostTestOps::default()) as Rc<dyn FleetOps>;
        let ctx = || test_context(&app);

        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::RefreshFleet,
                ctx()
            )),
            BrowserAnswer::Fleet(Ok(_), _)
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::RefreshJobs,
                ctx()
            )),
            BrowserAnswer::Jobs(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::FetchLogs,
                ctx()
            )),
            BrowserAnswer::Logs { .. }
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::RefreshSessions,
                ctx()
            )),
            BrowserAnswer::Sessions(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Peek {
                    host: "edge".to_owned(),
                    session: "s".to_owned(),
                    backend: Backend::Tmux,
                },
                ctx(),
            )),
            BrowserAnswer::Peek { result: Ok(_), .. }
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::HostDetail {
                    host: "edge".to_owned()
                },
                ctx(),
            )),
            BrowserAnswer::HostDetail { result: Ok(_), .. }
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                ops,
                Effect::JobDetail {
                    job: "j1".to_owned()
                },
                ctx(),
            )),
            BrowserAnswer::JobDetail(Ok(_))
        ));
    }

    #[test]
    fn execute_effect_dispatches_catalog_and_unsupported_routes() {
        let app = App::new(Vec::new());
        let ops = Rc::new(HostTestOps::default()) as Rc<dyn FleetOps>;
        let ctx = || test_context(&app);

        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Ping {
                    host: "edge".to_owned()
                },
                ctx(),
            )),
            BrowserAnswer::Ping(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::FreeSlots,
                ctx()
            )),
            BrowserAnswer::FreeSlots(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::IdleGpus,
                ctx()
            )),
            BrowserAnswer::IdleGpus(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::History,
                ctx()
            )),
            BrowserAnswer::History(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Ledger,
                ctx()
            )),
            BrowserAnswer::Ledger(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Checks,
                ctx()
            )),
            BrowserAnswer::Checks(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Plans,
                ctx()
            )),
            BrowserAnswer::Plans(Ok(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::RevokePlan {
                    token: "t".to_owned()
                },
                ctx(),
            )),
            BrowserAnswer::RevokePlan { result: Ok(_), .. }
        ));
        assert!(matches!(
            block_on(execute::execute_effect(ops, Effect::None, ctx())),
            BrowserAnswer::History(Err(_))
        ));
    }

    #[test]
    fn execute_actions_confirm_run_and_sync() {
        let app = App::new(Vec::new());
        let test_ops = Rc::new(HostTestOps::default());
        let ops = Rc::clone(&test_ops) as Rc<dyn FleetOps>;

        let run_ctx = test_context(&app);
        run_ctx.pending.borrow_mut().run = Some(PendingPlan::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["K=V".to_owned()],
            token: "tok".to_owned(),
            selection: run_ctx.selection.clone(),
            expires_at: u64::MAX,
        });
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::ConfirmRun {
                    host_set: "@all".to_owned(),
                    command: vec!["true".to_owned()],
                    cwd: None,
                    env: vec!["K=V".to_owned()],
                    plan_token: "tok".to_owned(),
                },
                run_ctx,
            )),
            BrowserAnswer::Run {
                result: Ok(RunAnswer::Rows(_)),
                ..
            }
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::ConfirmRun {
                    host_set: "@all".to_owned(),
                    command: vec!["true".to_owned()],
                    cwd: None,
                    env: Vec::new(),
                    plan_token: "missing".to_owned(),
                },
                test_context(&app),
            )),
            BrowserAnswer::Run { result: Err(_), .. }
        ));

        test_ops.sync_plan.store(true, Ordering::Relaxed);
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Sync {
                    profile: "code".to_owned(),
                    on: None,
                    plan: true,
                },
                test_context(&app),
            )),
            BrowserAnswer::Sync {
                result: Ok(Gated::Plan(_)),
                ..
            }
        ));
        let sync_ctx = test_context(&app);
        let mut planned_sync = SyncRequest::new("code");
        planned_sync.plan_token = Some("st".to_owned());
        sync_ctx.pending.borrow_mut().sync = Some(PendingPlan::Sync {
            request: planned_sync,
            selection: sync_ctx.selection.clone(),
            expires_at: u64::MAX,
        });
        assert!(matches!(
            block_on(execute::execute_effect(
                ops,
                Effect::Sync {
                    profile: "code".to_owned(),
                    on: None,
                    plan: false,
                },
                sync_ctx,
            )),
            BrowserAnswer::Sync {
                result: Ok(Gated::Completed(_)),
                ..
            }
        ));
    }

    #[test]
    fn execute_actions_submit_resume_cancel_and_wake() {
        let mut app = App::new(Vec::new());
        app.submit_text_mode = true;
        let ops = Rc::new(HostTestOps::default()) as Rc<dyn FleetOps>;

        let invalid_submit = execute::execute_effect(
            Rc::clone(&ops),
            Effect::Submit {
                manifest: "   ".to_owned(),
                token: "once".to_owned(),
                on: None,
                plan: true,
            },
            test_context(&app),
        );
        assert!(matches!(
            block_on(invalid_submit),
            BrowserAnswer::Submit { result: Err(_), .. }
        ));

        let valid_submit = execute::execute_effect(
            Rc::clone(&ops),
            Effect::Submit {
                manifest: "[job]\n".to_owned(),
                token: "once".to_owned(),
                on: None,
                plan: false,
            },
            test_context(&app),
        );
        assert!(matches!(
            block_on(valid_submit),
            BrowserAnswer::Submit { result: Ok(_), .. }
        ));

        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Resume {
                    manifest: "m".to_owned(),
                    run_id: None,
                    on: None,
                },
                test_context(&app),
            )),
            BrowserAnswer::Resume {
                result: Ok(Gated::Completed(_))
            }
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::Cancel {
                    job: "j".to_owned()
                },
                test_context(&app),
            )),
            BrowserAnswer::Cancel { result: Ok(_) }
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                ops,
                Effect::Wake {
                    host: "edge".to_owned()
                },
                test_context(&app),
            )),
            BrowserAnswer::Wake { result: Err(_) }
        ));
    }

    #[test]
    fn execute_watch_control_covers_heartbeat_status_stop_and_errors() {
        let mut app = App::new(Vec::new());
        let test_ops = Rc::new(HostTestOps::default());
        let ops = Rc::clone(&test_ops) as Rc<dyn FleetOps>;

        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::WatchHeartbeat,
                test_context(&app),
            )),
            BrowserAnswer::WatchHeartbeat(Err(_))
        ));

        app.watch_operation = Some("op-1".to_owned());
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::WatchStatus,
                test_context(&app),
            )),
            BrowserAnswer::WatchStatus(Err(_))
        ));

        let control = WatchControlId::try_new("browser-watch-control").unwrap();
        app.watch_control_id = Some(control);
        app.watch_operation = Some(String::new());
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::WatchStop,
                test_context(&app),
            )),
            BrowserAnswer::WatchStop(Err(_))
        ));

        app.watch_operation = Some("op-1".to_owned());
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::WatchHeartbeat,
                test_context(&app),
            )),
            BrowserAnswer::WatchStatus(Ok(_))
        ));
        test_ops.fail_heartbeat.store(true, Ordering::Relaxed);
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::WatchHeartbeat,
                test_context(&app),
            )),
            BrowserAnswer::WatchStatus(Ok(_))
        ));
        test_ops.fail_watch_status.store(true, Ordering::Relaxed);
        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::WatchHeartbeat,
                test_context(&app),
            )),
            BrowserAnswer::WatchHeartbeat(Err(_))
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                ops,
                Effect::WatchStop,
                test_context(&app),
            )),
            BrowserAnswer::WatchStop(Ok(_))
        ));
    }

    #[test]
    fn execute_watch_start_helpers_cover_validation_and_gang_run_id() {
        let mut app = App::new(Vec::new());
        let ops = Rc::new(HostTestOps::default()) as Rc<dyn FleetOps>;

        assert!(matches!(
            block_on(execute::execute_effect(
                Rc::clone(&ops),
                Effect::WatchGangStart {
                    gang_id: "g".to_owned(),
                    run_id: Some("bad-run".to_owned()),
                    on: "@all".to_owned(),
                    plan: true,
                },
                test_context(&app),
            )),
            BrowserAnswer::WatchStartUnavailable(_)
        ));
        assert!(matches!(
            block_on(execute::execute_effect(
                ops,
                Effect::WatchStart {
                    profile: "code".to_owned(),
                    on: None,
                    plan: true,
                },
                test_context(&app),
            )),
            BrowserAnswer::WatchStartUnavailable(_)
        ));

        let control = WatchControlId::try_new("browser-watch-control").unwrap();
        let sync_req = WatchStartRequest {
            control_id: control.clone(),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: None,
            snapshot: None,
        };
        let bad_kind: Result<WatchStartAnswer, OpsError> =
            Ok(WatchStartAnswer::Started(WatchStarted {
                operation_id: "o".to_owned(),
                kind: WatchKind::Gang,
                lifecycle: WatchLifecycle::Running,
                summary: "s".to_owned(),
                snapshot: None,
                lease_secs: 10,
            }));
        assert!(execute::invalid_started_watch(&bad_kind, &sync_req));
        let ok_sync: Result<WatchStartAnswer, OpsError> =
            Ok(WatchStartAnswer::Started(WatchStarted {
                operation_id: "o".to_owned(),
                kind: WatchKind::Sync,
                lifecycle: WatchLifecycle::Running,
                summary: "s".to_owned(),
                snapshot: None,
                lease_secs: 10,
            }));
        assert!(!execute::invalid_started_watch(&ok_sync, &sync_req));
        app.watch_control_id = Some(control);
        let prep = execute::prepare_watch_start_request(&test_context(&app), sync_req.spec, true);
        assert!(prep.is_continue());
    }

    #[test]
    fn executor_dispatch_queue_http_refusal_and_replace_source() {
        let mut initial = App::new(Vec::new());
        initial.face = Face::Browser;
        let app = Rc::new(RefCell::new(initial));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));

        runtime.dispatch(Effect::Quit);
        assert_eq!(app.borrow().failure.as_deref(), Some(app::BROWSER_QUIT));
        runtime.dispatch(Effect::Confirm {
            plan: "p".to_owned(),
            then: Box::new(Effect::None),
        });
        assert!(matches!(app.borrow().overlay, Overlay::Confirm { .. }));
        runtime.dispatch(Effect::Exec {
            what: ExecTarget::Shell {
                host: "edge".to_owned(),
            },
            how: Placement::Suspend,
        });
        assert_eq!(
            app.borrow().status,
            "Open a shell on edge from the terminal cockpit."
        );
        runtime.dispatch(Effect::Exec {
            what: ExecTarget::Attach {
                host: "edge".to_owned(),
                session: "s".to_owned(),
                backend: "tmux".to_owned(),
            },
            how: Placement::Suspend,
        });
        assert_eq!(
            app.borrow().status,
            "Attach to edge/s from the terminal cockpit."
        );
        runtime.dispatch(Effect::Exec {
            what: ExecTarget::EditConfig,
            how: Placement::Suspend,
        });
        assert!(app.borrow().status.contains("machine holding"));
        runtime.dispatch(Effect::ProposeHost {
            alias: "h".to_owned(),
        });
        assert!(app.borrow().status.contains("server-owned inventory"));

        assert!(runtime.current_http().is_none());
        let ops = Rc::new(HostTestOps::default()) as Rc<dyn FleetOps>;
        "http://127.0.0.1:9".clone_into(&mut runtime.base.borrow_mut());
        runtime.replace_source(Some(ops));
        assert!(runtime.current_http().is_none());
        *runtime.saved_token.borrow_mut() = "saved-tok".to_owned();
        assert!(runtime.current_http().is_some());
        *runtime.unsaved_token.borrow_mut() = Some("unsaved-tok".to_owned());
        assert!(runtime.current_http().is_some());

        runtime.book.borrow_mut().enabled = false;
        runtime.dispatch(Effect::RefreshFleet);
        assert!(
            runtime
                .book
                .borrow()
                .deferred
                .contains_key(&RequestSlot::Fleet)
        );
        runtime.dispatch(Effect::Cancel {
            job: "j1".to_owned(),
        });
        assert!(app.borrow().status.contains("already pending"));

        for i in 0..MAX_QUEUED_REVOKES {
            runtime.dispatch(Effect::RevokePlan {
                token: format!("t-{i}"),
            });
        }
        runtime.dispatch(Effect::RevokePlan {
            token: "t-overflow".to_owned(),
        });
        assert_eq!(app.borrow().status, REVOKE_QUEUE_DROPPED);
        runtime.dispatch(Effect::RevokePlan {
            token: "t-overflow".to_owned(),
        });

        runtime.replace_source(None);
        assert!(runtime.ops.borrow().is_none());
    }

    #[test]
    fn executor_token_refused_key_retry_and_refresh_modes() {
        let mut initial = App::new(Vec::new());
        initial.face = Face::Browser;
        initial.view = View::Sync;
        initial.load_failed(View::Sync, "sync failed");
        let app = Rc::new(RefCell::new(initial));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));

        runtime.key(Key::Char('r'));
        assert!(app.borrow().load_errors.contains_key(&View::Sync));

        *runtime.unsaved_token.borrow_mut() = Some("bad".to_owned());
        runtime.token_refused();
        assert_eq!(app.borrow().failure.as_deref(), Some(TOKEN_REFUSED_UNSAVED));
        runtime.token_refused();
        assert_eq!(app.borrow().failure.as_deref(), Some(TOKEN_REFUSED_SAVED));

        app.borrow_mut().overlay = Overlay::Submit;
        app.borrow_mut().submit_plan_token = Some("sub-tok".to_owned());
        runtime.key(Key::Char('z'));
        assert!(app.borrow().submit_plan_token.is_none());
        assert!(EffectExecutor::key_dismisses_private(
            &Overlay::Submit,
            Key::Char('q'),
            false
        ));
        assert!(!EffectExecutor::key_dismisses_private(
            &Overlay::Submit,
            Key::Char('q'),
            true
        ));
        assert!(EffectExecutor::key_discards_plan(
            &Overlay::Confirm {
                plan: String::new(),
                then: Box::new(Effect::None),
            },
            Key::Char('n'),
            false
        ));

        {
            let mut app = app.borrow_mut();
            app.overlay = Overlay::Detail {
                title: "d".to_owned(),
                body: Vec::new(),
            };
            app.view = View::Sessions;
            app.repeek = false;
        }
        assert_eq!(runtime.refresh_effect(), None);
        {
            let mut app = app.borrow_mut();
            app.overlay = Overlay::None;
            app.view = View::Logs;
            app.follow = true;
            app.log_job = Some("j".to_owned());
        }
        assert_eq!(runtime.refresh_effect(), Some(Effect::FetchLogs));
        {
            let mut app = app.borrow_mut();
            app.view = View::Sync;
            app.watch_operation = Some("w".to_owned());
            app.watch_lifecycle = Some(WatchLifecycle::Starting);
        }
        assert_eq!(runtime.refresh_effect(), Some(Effect::WatchHeartbeat));
        app.borrow_mut().watch_lifecycle = Some(WatchLifecycle::Cancelled);
        assert_eq!(runtime.refresh_effect(), None);

        let ops = Rc::new(HostTestOps::default()) as Rc<dyn FleetOps>;
        *runtime.ops.borrow_mut() = Some(ops);
        app.borrow_mut().view = View::Jobs;
        app.borrow_mut().watch_lifecycle = Some(WatchLifecycle::Running);
        runtime.book.borrow_mut().visible = false;
        runtime.book.borrow_mut().enabled = true;
        runtime.refresh_due_at(RefreshMode::Force, Some(100));
        assert!(
            runtime
                .book
                .borrow()
                .deferred
                .contains_key(&RequestSlot::Jobs)
        );
        runtime.book.borrow_mut().visible = true;
        runtime.book.borrow_mut().enabled = false;
        runtime.refresh_due_at(RefreshMode::IfDue, Some(100));
        runtime.refresh_due_at(RefreshMode::IfDue, Some(10_000));
    }

    #[test]
    fn executor_finish_remembers_every_plan_variant() {
        let mut initial = App::new(Vec::new());
        initial.face = Face::Browser;
        initial.view = View::Config;
        let app = Rc::new(RefCell::new(initial));
        let ops = Rc::new(HostTestOps::default()) as Rc<dyn FleetOps>;
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        let run_id = Some("a".repeat(64));
        let mut sub = SubmitRequest::text("[job]\n", "once");
        sub.run_id.clone_from(&run_id);
        let mut res = ResumeRequest::new("m");
        res.run_id.clone_from(&run_id);

        let answers = [
            BrowserAnswer::Run {
                result: Ok(RunAnswer::NeedsConfirmation {
                    token: "r".to_owned(),
                    expires_at: u64::MAX,
                    summary: "s".to_owned(),
                }),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
            BrowserAnswer::Sync {
                request: SyncRequest::new("c"),
                result: Ok(Gated::Plan(make_plan("s", None, SyncRequest::new("c")))),
            },
            BrowserAnswer::Submit {
                request: sub.clone(),
                result: Ok(Gated::Plan(make_plan("sb", run_id.clone(), sub))),
            },
            BrowserAnswer::Resume {
                result: Ok(Gated::Plan(make_plan("rs", run_id, res))),
            },
            BrowserAnswer::Cancel {
                result: Ok(Gated::Plan(make_plan("c", None, CancelRequest::new("j")))),
            },
            BrowserAnswer::Wake {
                result: Ok(Gated::Plan(make_plan("w", None, WakeRequest::new("d")))),
            },
        ];

        for answer in answers {
            let mut ticket = runtime
                .book
                .borrow_mut()
                .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
                .expect("action ticket starts");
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
        }

        let pending = runtime.pending.borrow();
        assert!(pending.run.is_some() && pending.sync.is_some() && pending.submit.is_some());
        assert!(pending.resume.is_some() && pending.cancel.is_some() && pending.wake.is_some());
    }

    #[test]
    fn plans_and_requests_cover_all_variants_and_flags() {
        let mut app = App::new(Vec::new());
        let base_flags = SelectionSnapshot::from_app(&app).flags;
        app.log_stderr = true;
        assert!(SelectionSnapshot::from_app(&app).flags != base_flags);
        app.follow = true;
        app.jobs_all = true;
        app.show_free = true;
        app.gpus_only = true;
        app.group_by_manifest = true;
        app.submit_drain = true;
        app.submit_text_mode = true;
        assert!(
            SelectionSnapshot::from_app(&app)
                .flags
                .contains(SelectionFlags::SUBMIT_TEXT_MODE)
        );

        let expected_kinds = [
            (RequestSlot::Fleet, RequestKind::Fleet),
            (RequestSlot::Jobs, RequestKind::Jobs),
            (RequestSlot::Logs, RequestKind::Logs),
            (RequestSlot::Sessions, RequestKind::Sessions),
            (RequestSlot::Peek, RequestKind::Sessions),
            (RequestSlot::HostDetail, RequestKind::Detail),
            (RequestSlot::JobDetail, RequestKind::Detail),
            (RequestSlot::History, RequestKind::Detail),
            (RequestSlot::Plans, RequestKind::Detail),
            (RequestSlot::Ping, RequestKind::Detail),
            (RequestSlot::FreeSlots, RequestKind::Detail),
            (RequestSlot::IdleGpus, RequestKind::Detail),
            (RequestSlot::Ledger, RequestKind::Detail),
            (RequestSlot::Checks, RequestKind::Detail),
            (RequestSlot::Preview, RequestKind::Detail),
            (RequestSlot::RevokePlan, RequestKind::Detail),
            (RequestSlot::Profiles, RequestKind::Profiles),
            (RequestSlot::Action, RequestKind::Action),
        ];
        for (slot, kind) in expected_kinds {
            assert_eq!(requests::shared_request_kind(slot), kind);
        }

        let sel = SelectionSnapshot::from_app(&app);
        let pending = Rc::new(RefCell::new(PendingPlans::default()));
        let mut sync_req = SyncRequest::new("code");
        assert_eq!(plans::take_sync_plan(&pending, &sync_req, &sel), Ok(None));
        sync_req.plan_token = Some("sync-t".to_owned());
        pending.borrow_mut().sync = Some(PendingPlan::Sync {
            request: sync_req.clone(),
            selection: sel.clone(),
            expires_at: u64::MAX,
        });
        assert_eq!(
            plans::take_sync_plan(&pending, &sync_req, &sel),
            Ok(Some("sync-t".to_owned()))
        );
        pending.borrow_mut().sync = Some(PendingPlan::Sync {
            request: SyncRequest::new("other"),
            selection: sel.clone(),
            expires_at: u64::MAX,
        });
        assert!(plans::take_sync_plan(&pending, &sync_req, &sel).is_err());

        let mut file_sub = SubmitRequest {
            manifest: ManifestInput::File("f.toml".to_owned()),
            idempotency_token: "id".to_owned(),
            on: None,
            drain: false,
            plan_only: false,
            plan_token: Some("t".to_owned()),
            run_id: Some("a".repeat(64)),
            content_identity: None,
        };
        pending.borrow_mut().submit = Some(PendingPlan::Submit {
            request: SubmitRequest::text("[job]\n", "id"),
            selection: sel,
            expires_at: u64::MAX,
        });
        assert!(
            plans::take_submit_plan(&pending, &mut file_sub, &SelectionSnapshot::from_app(&app))
                .is_err()
        );

        assert!(plans::answer_mutation_completed(
            &BrowserAnswer::RevokePlan {
                result: Ok("ok".to_owned()),
                plans: Ok(Vec::new()),
            }
        ));
        assert!(!plans::answer_mutation_completed(&BrowserAnswer::Ping(Ok(
            "pong".to_owned()
        ))));
        assert!(plans::answer_plan_token(&BrowserAnswer::Ping(Ok("pong".to_owned()))).is_none());
    }

    #[test]
    fn plans_answer_tokens_and_completions_cover_all_variants() {
        let run_id = Some("a".repeat(64));
        let mut sub = SubmitRequest::text("[job]\n", "once");
        sub.run_id.clone_from(&run_id);
        let mut res = ResumeRequest::new("m");
        res.run_id.clone_from(&run_id);
        let watch_req = WatchStartRequest {
            control_id: WatchControlId::try_new("browser-watch-control").unwrap(),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: None,
        };

        let plan_answers = [
            (
                BrowserAnswer::Run {
                    result: Ok(RunAnswer::NeedsConfirmation {
                        token: "r".to_owned(),
                        expires_at: 99,
                        summary: "s".to_owned(),
                    }),
                    outcomes: Vec::new(),
                    host_set: "@all".to_owned(),
                    command: vec!["true".to_owned()],
                    cwd: None,
                    env: Vec::new(),
                },
                "r",
            ),
            (
                BrowserAnswer::Sync {
                    request: SyncRequest::new("c"),
                    result: Ok(Gated::Plan(make_plan("s", None, SyncRequest::new("c")))),
                },
                "s",
            ),
            (
                BrowserAnswer::Submit {
                    request: sub.clone(),
                    result: Ok(Gated::Plan(make_plan("sb", run_id.clone(), sub.clone()))),
                },
                "sb",
            ),
            (
                BrowserAnswer::Resume {
                    result: Ok(Gated::Plan(make_plan("rs", run_id, res))),
                },
                "rs",
            ),
            (
                BrowserAnswer::Cancel {
                    result: Ok(Gated::Plan(make_plan("cn", None, CancelRequest::new("j")))),
                },
                "cn",
            ),
            (
                BrowserAnswer::Wake {
                    result: Ok(Gated::Plan(make_plan("wk", None, WakeRequest::new("d")))),
                },
                "wk",
            ),
            (
                BrowserAnswer::WatchStart {
                    request: watch_req.clone(),
                    result: Ok(WatchStartAnswer::Planned {
                        plan_token: "wt".to_owned(),
                        expires_at: 99,
                        summary: "w".to_owned(),
                        request: watch_req.clone(),
                    }),
                },
                "wt",
            ),
        ];
        for (answer, expected) in plan_answers {
            assert_eq!(plans::answer_plan_token(&answer).as_deref(), Some(expected));
            assert!(!plans::answer_mutation_completed(&answer));
        }
    }

    #[test]
    fn plans_answer_completions_and_remember_cover_variants() {
        let app = App::new(Vec::new());
        let sel = SelectionSnapshot::from_app(&app);
        let sub = SubmitRequest::text("[job]\n", "once");
        let watch_req = WatchStartRequest {
            control_id: WatchControlId::try_new("browser-watch-control").unwrap(),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: None,
        };

        assert!(plans::answer_mutation_completed(&BrowserAnswer::Sync {
            request: SyncRequest::new("c"),
            result: Ok(Gated::Completed(SyncAnswer {
                schema: "1".to_owned(),
                ok: true,
                profile: "c".to_owned(),
                direction: "push".to_owned(),
                hosts: Vec::new(),
                results: Vec::new(),
                summary: SyncSummary {
                    total: 0,
                    ok: 0,
                    failed: 0,
                },
            })),
        }));
        assert!(plans::answer_mutation_completed(&BrowserAnswer::Submit {
            request: sub,
            result: Ok(Gated::Completed(SubmitAnswer::Already(AlreadySubmitted {
                schema: "1".to_owned(),
                ok: true,
                idempotent: true,
                manifest_id: "m".to_owned(),
                run_id: None,
                note: "ok".to_owned(),
            }))),
        }));
        assert!(plans::answer_mutation_completed(
            &BrowserAnswer::WatchStart {
                request: watch_req,
                result: Ok(WatchStartAnswer::Started(WatchStarted {
                    operation_id: "op".to_owned(),
                    kind: WatchKind::Sync,
                    lifecycle: WatchLifecycle::Running,
                    summary: "ok".to_owned(),
                    snapshot: None,
                    lease_secs: 10,
                })),
            }
        ));
        assert!(plans::answer_mutation_completed(&BrowserAnswer::WatchStop(
            Ok(WatchStopped {
                operation_id: "op".to_owned(),
                lifecycle: WatchLifecycle::Cancelled,
                detached: false,
                summary: "ok".to_owned(),
            })
        )));

        let mut pending = PendingPlans::default();
        plans::remember_submit_plan(
            &mut pending,
            &BrowserAnswer::Ping(Ok("no".to_owned())),
            &sel,
        );
        assert!(pending.submit.is_none());
        plans::remember_resume_plan(
            &mut pending,
            &BrowserAnswer::Ping(Ok("no".to_owned())),
            &sel,
        );
        assert!(pending.resume.is_none());
    }

    #[test]
    fn absorb_error_branches_cover_run_cancel_wake_resume_and_submit() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Run {
                result: Err(OpsError::refused("run err")),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("run err"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Cancel {
                result: Err(OpsError::refused("cancel err")),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("cancel err"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Wake {
                result: Err(OpsError::refused("wake err")),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("wake err"));

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Resume {
                result: Err(OpsError::refused("resume err")),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("resume err"));

        let sub_req = SubmitRequest::text("[job]\n", "tok");
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Submit {
                request: sub_req,
                result: Err(OpsError::refused("submit err")),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("submit err"));
    }

    #[test]
    fn absorb_and_execute_watch_validation_cover_gang_and_sync_mismatches() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let control = WatchControlId::try_new("browser-watch-control").unwrap();
        let run_id = RunId::parse("a".repeat(64)).unwrap();

        let sync_req = WatchStartRequest {
            control_id: control.clone(),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: None,
        };
        let gang_req = WatchStartRequest {
            control_id: control,
            spec: WatchSpec::Gang(GangWatchSpec {
                gang_id: "g".to_owned(),
                run_id: Some(run_id.clone()),
                on: "@all".to_owned(),
                interval_secs: 2,
                grace_secs: 30,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: Some(GangWatchSnapshot {
                manifest_id: "g".to_owned(),
                run_id: Some(run_id),
                found_on: "edge".to_owned(),
                members: Vec::new(),
                policy: WatchPolicy::Kill,
                grace_secs: 30,
            }),
        };
        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchStart {
                request: sync_req.clone(),
                result: Ok(WatchStartAnswer::Planned {
                    plan_token: "wp".to_owned(),
                    expires_at: 99,
                    summary: "mismatch".to_owned(),
                    request: gang_req.clone(),
                }),
            },
        );
        assert!(
            app.failure
                .as_deref()
                .is_some_and(|f| f.contains("fresh plan"))
        );

        absorb::absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::WatchStart {
                request: gang_req.clone(),
                result: Ok(WatchStartAnswer::Started(WatchStarted {
                    operation_id: "op-g".to_owned(),
                    kind: WatchKind::Gang,
                    lifecycle: WatchLifecycle::Running,
                    summary: "gang started".to_owned(),
                    snapshot: gang_req.snapshot.clone(),
                    lease_secs: 30,
                })),
            },
        );
        assert_eq!(app.watch_gang_id.as_deref(), Some("g"));
        assert!(app.status.contains("gang started"));

        let started_gang: Result<WatchStartAnswer, OpsError> =
            Ok(WatchStartAnswer::Started(WatchStarted {
                operation_id: "op-g".to_owned(),
                kind: WatchKind::Gang,
                lifecycle: WatchLifecycle::Running,
                summary: "gang".to_owned(),
                snapshot: gang_req.snapshot.clone(),
                lease_secs: 30,
            }));
        assert!(!execute::invalid_started_watch(&started_gang, &gang_req));
        let unexpected_snap: Result<WatchStartAnswer, OpsError> =
            Ok(WatchStartAnswer::Started(WatchStarted {
                operation_id: "op-s".to_owned(),
                kind: WatchKind::Sync,
                lifecycle: WatchLifecycle::Running,
                summary: "sync".to_owned(),
                snapshot: gang_req.snapshot,
                lease_secs: 30,
            }));
        assert!(execute::invalid_started_watch(&unexpected_snap, &sync_req));
    }
}

/// Decisions that earlier suites reached but never told apart from their
/// opposites: each test pins one refusal, retry, deadline or plan match.
#[cfg(not(target_arch = "wasm32"))]
mod decision_edges {
    use super::host_coverage;
    use crate::execute::BrowserAnswer;
    use crate::executor::{EffectExecutor, RefreshMode};
    use crate::plans::{PendingPlan, PendingPlans};
    use crate::requests::{RequestSlot, SelectionSnapshot};
    use crate::{BROWSER_MANIFEST, absorb, plans, requests};
    use spacedeck::contract::Summary;
    use spacedeck::run::RunId;
    use spacedeck_tui::adapter::Freshness;
    use spacedeck_tui::app::{Input, InputKind, Overlay};
    use spacedeck_tui::ops::{
        CancelRequest, CancelSummary, Cancelled, CannedOps, GangWatchSnapshot, GangWatchSpec,
        Gated, OpsError, Plan, SubmitRequest, SyncWatchSpec, WakeRequest, WatchControlId,
        WatchKind, WatchLifecycle, WatchPolicy, WatchSpec, WatchStartAnswer, WatchStartRequest,
        WatchStarted, Woken,
    };
    use spacedeck_tui::{App, Effect, FleetOps, Key, RequestAccess, View};
    use std::cell::RefCell;
    use std::rc::Rc;

    fn plan<R>(token: &str, run_id: Option<String>, request: R) -> Plan<R> {
        Plan {
            action: "submit".to_owned(),
            ..host_coverage::make_plan(token, run_id, request)
        }
    }

    fn runtime_on(view: View) -> (Rc<RefCell<App>>, EffectExecutor) {
        let mut initial = App::new(Vec::new());
        initial.view = view;
        let app = Rc::new(RefCell::new(initial));
        let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        (app, runtime)
    }

    #[test]
    fn a_due_refresh_starts_at_its_deadline_and_not_a_millisecond_before() {
        let (app, runtime) = runtime_on(View::Fleet);
        // A hidden tab defers the refresh it would send, so the decision is
        // visible without a browser executor.
        runtime.book.borrow_mut().visible = false;
        for (now, due) in [(9_999, false), (10_000, true), (10_001, true)] {
            runtime.book.borrow_mut().deferred.clear();
            app.borrow_mut().refresh_deadline_ms = Some(10_000);
            runtime.refresh_due_at(RefreshMode::IfDue, Some(now));
            assert_eq!(
                runtime
                    .book
                    .borrow()
                    .deferred
                    .get(&RequestSlot::Fleet)
                    .cloned(),
                due.then_some(Effect::RefreshFleet),
                "now={now}"
            );
            assert_eq!(
                app.borrow().refresh_deadline_ms != Some(10_000),
                due,
                "a due refresh reschedules its deadline; now={now}"
            );
        }
    }

    #[test]
    fn logs_refresh_only_while_following_a_selected_job_and_sessions_refresh_bare() {
        let (app, runtime) = runtime_on(View::Logs);
        let job = || Some("job-1".to_owned());
        for (follow, log_job, expected) in [
            (true, job(), Some(Effect::FetchLogs)),
            (false, job(), None),
            (true, None, None),
            (false, None, None),
        ] {
            {
                let mut app = app.borrow_mut();
                app.follow = follow;
                app.log_job.clone_from(&log_job);
            }
            assert_eq!(
                runtime.refresh_effect(),
                expected,
                "follow={follow} log_job={log_job:?}"
            );
        }
        app.borrow_mut().view = View::Sessions;
        assert_eq!(runtime.refresh_effect(), Some(Effect::RefreshSessions));
    }

    #[test]
    fn any_key_but_approval_or_scrolling_dismisses_private_inputs_under_a_confirmation() {
        let confirm = Overlay::Confirm {
            plan: "run true".to_owned(),
            then: Box::new(Effect::None),
        };
        for (key, dismisses) in [
            (Key::Char('n'), true),
            (Key::Esc, true),
            (Key::Enter, true),
            (Key::Char('y'), false),
            (Key::Char('j'), false),
            (Key::Down, false),
            (Key::Char('u'), false),
        ] {
            assert_eq!(
                EffectExecutor::key_dismisses_private(&confirm, key, false),
                dismisses,
                "{key:?}"
            );
        }
    }

    /// A Sync runtime with a failed profile read and a usable page token.
    ///
    /// The profile and watch-status slots are held, so a request the key
    /// starts is refused by the book instead of being spawned on a host that
    /// has no browser executor.
    fn failed_profiles_runtime() -> (Rc<RefCell<App>>, EffectExecutor) {
        let (app, runtime) = runtime_on(View::Sync);
        app.borrow_mut().load_failed(View::Sync, "profiles failed");
        *runtime.unsaved_token.borrow_mut() = Some("token".to_owned());
        "http://127.0.0.1:9".clone_into(&mut runtime.base.borrow_mut());
        for slot in [
            RequestSlot::Profiles,
            requests::request_kind(&Effect::WatchStatus).slot,
        ] {
            let held =
                runtime
                    .book
                    .borrow_mut()
                    .begin(&app.borrow(), slot, RequestAccess::ReadOnly);
            assert!(held.is_some(), "{slot:?} is held");
        }
        (app, runtime)
    }

    /// A case name, the key, the state it meets, and whether it retries.
    type RetryRow = (&'static str, Key, fn(&mut App), bool);

    #[test]
    fn r_retries_a_failed_profile_read_only_on_a_bare_sync_view() {
        let rows: [RetryRow; 7] = [
            ("bare sync view", Key::Char('r'), |_| {}, true),
            ("another key", Key::Char('z'), |_| {}, false),
            (
                "another view",
                Key::Char('r'),
                |app| app.view = View::Logs,
                false,
            ),
            (
                "a focused field",
                Key::Char('r'),
                |app| {
                    app.input = Some(Input {
                        kind: InputKind::Filter,
                        buffer: String::new(),
                    });
                },
                false,
            ),
            (
                "an open overlay",
                Key::Char('r'),
                |app| app.overlay = Overlay::Help,
                false,
            ),
            (
                "an attached watch",
                Key::Char('r'),
                |app| app.watch_operation = Some("watch-1".to_owned()),
                false,
            ),
            (
                "no failed read",
                Key::Char('r'),
                |app| {
                    app.load_errors.remove(&View::Sync);
                },
                false,
            ),
        ];
        for (name, key, setup, retried) in rows {
            let (app, runtime) = failed_profiles_runtime();
            {
                let mut app = app.borrow_mut();
                setup(&mut app);
                "before the key".clone_into(&mut app.status);
            }
            runtime.key(key);
            // The retry clears the status line for the request's own busy
            // mark; any other key reaches the shared app, which keeps the
            // line or says why there is nothing to re-read.
            let status = app.borrow().status.clone();
            assert_eq!(status.is_empty(), retried, "{name}: status {status:?}");
        }
    }

    #[test]
    fn an_inline_submit_plan_confirms_the_planned_text_not_the_page_label() {
        let run_id = Some("a".repeat(64));
        let text = "[job]\ncommand = [\"true\"]\n";
        for (text_mode, manifest) in [(true, text), (false, BROWSER_MANIFEST)] {
            let mut app = App::new(Vec::new());
            let mut fresh = Freshness::default();
            // The modal's `y` closed it before the plan arrived, so the plan
            // goes to the ordinary confirmation overlay.
            app.submit_text_mode = text_mode;
            let mut request = SubmitRequest::text(text, "once");
            request.run_id.clone_from(&run_id);
            absorb::absorb_browser_answer(
                &mut app,
                &mut fresh,
                BrowserAnswer::Submit {
                    request: request.clone(),
                    result: Ok(Gated::Plan(plan("submit-plan", run_id.clone(), request))),
                },
            );
            let Overlay::Confirm { then, .. } = &app.overlay else {
                panic!(
                    "text_mode={text_mode}: no confirmation, failure {:?}",
                    app.failure
                );
            };
            assert!(
                matches!(
                    then.as_ref(),
                    Effect::Submit { manifest: confirmed, plan: false, .. } if confirmed == manifest
                ),
                "text_mode={text_mode}: {then:?}"
            );
        }
    }

    fn run_id(digit: &str) -> RunId {
        RunId::parse(digit.repeat(64)).expect("a run id")
    }

    fn gang_watch(
        requested: Option<RunId>,
        snapshot: Option<GangWatchSnapshot>,
    ) -> WatchStartRequest {
        WatchStartRequest {
            control_id: WatchControlId::try_new("browser-watch-control").expect("a control id"),
            spec: WatchSpec::Gang(GangWatchSpec {
                gang_id: "gang".to_owned(),
                run_id: requested,
                on: "@all".to_owned(),
                interval_secs: 2,
                grace_secs: 30,
            }),
            plan_only: true,
            plan_token: None,
            snapshot,
        }
    }

    fn gang_snapshot(run: &RunId) -> GangWatchSnapshot {
        GangWatchSnapshot {
            manifest_id: "gang".to_owned(),
            run_id: Some(run.clone()),
            found_on: "edge".to_owned(),
            members: Vec::new(),
            policy: WatchPolicy::Kill,
            grace_secs: 30,
        }
    }

    #[test]
    fn a_gang_watch_plan_must_name_the_requested_coordinated_run() {
        let planned_run = run_id("a");
        for (requested, accepted) in [
            (Some(run_id("a")), true),
            (None, true),
            (Some(run_id("b")), false),
        ] {
            let mut app = App::new(Vec::new());
            let mut fresh = Freshness::default();
            let planned = gang_watch(Some(planned_run.clone()), Some(gang_snapshot(&planned_run)));
            absorb::absorb_browser_answer(
                &mut app,
                &mut fresh,
                BrowserAnswer::WatchStart {
                    request: gang_watch(requested.clone(), None),
                    result: Ok(WatchStartAnswer::Planned {
                        plan_token: "watch-plan".to_owned(),
                        expires_at: u64::MAX,
                        summary: "watch gang".to_owned(),
                        request: planned,
                    }),
                },
            );
            assert_eq!(
                matches!(app.overlay, Overlay::Confirm { .. }),
                accepted,
                "requested {requested:?}: failure {:?}",
                app.failure
            );
            if !accepted {
                assert!(
                    app.failure
                        .as_deref()
                        .is_some_and(|failure| failure.contains("fresh plan")),
                    "{:?}",
                    app.failure
                );
            }
        }
    }

    #[test]
    fn a_started_watch_of_another_kind_or_shape_is_refused() {
        let run = run_id("a");
        let sync = WatchStartRequest {
            control_id: WatchControlId::try_new("browser-watch-control").expect("a control id"),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: None,
            snapshot: None,
        };
        let gang = gang_watch(Some(run.clone()), Some(gang_snapshot(&run)));
        let rows = [
            ("sync", sync.clone(), WatchKind::Sync, None, true),
            (
                "sync with a snapshot",
                sync.clone(),
                WatchKind::Sync,
                Some(gang_snapshot(&run)),
                false,
            ),
            ("gang for sync", sync, WatchKind::Gang, None, false),
            (
                "gang",
                gang.clone(),
                WatchKind::Gang,
                Some(gang_snapshot(&run)),
                true,
            ),
            (
                "gang without snapshot",
                gang.clone(),
                WatchKind::Gang,
                None,
                false,
            ),
            (
                "gang of another run",
                gang,
                WatchKind::Gang,
                Some(gang_snapshot(&run_id("b"))),
                false,
            ),
        ];
        for (name, request, kind, snapshot, accepted) in rows {
            let mut app = App::new(Vec::new());
            let mut fresh = Freshness::default();
            absorb::absorb_browser_answer(
                &mut app,
                &mut fresh,
                BrowserAnswer::WatchStart {
                    request,
                    result: Ok(WatchStartAnswer::Started(WatchStarted {
                        operation_id: "watch-1".to_owned(),
                        kind,
                        lifecycle: WatchLifecycle::Running,
                        summary: "watching".to_owned(),
                        snapshot,
                        lease_secs: 30,
                    })),
                },
            );
            assert_eq!(app.watch_operation.is_some(), accepted, "{name}");
            assert_eq!(
                app.failure
                    .as_deref()
                    .is_some_and(|failure| failure.contains("fresh plan")),
                !accepted,
                "{name}: {:?}",
                app.failure
            );
        }
    }

    #[test]
    fn a_held_submit_plan_is_spent_only_for_the_same_text_and_selection() {
        let mut app = App::new(Vec::new());
        let planned_selection = SelectionSnapshot::from_app(&app);
        app.view = View::Jobs;
        let moved_selection = SelectionSnapshot::from_app(&app);
        let rows = [
            ("same", "[job]\n", &planned_selection, true),
            (
                "other text",
                "[job]\nchanged = true\n",
                &planned_selection,
                false,
            ),
            ("other selection", "[job]\n", &moved_selection, false),
        ];
        for (name, text, selection, spent) in rows {
            let mut planned = SubmitRequest::text("[job]\n", "once");
            planned.run_id = Some("a".repeat(64));
            planned.plan_only = false;
            planned.plan_token = Some("submit-plan".to_owned());
            let pending = RefCell::new(PendingPlans {
                submit: Some(PendingPlan::Submit {
                    request: planned,
                    selection: planned_selection.clone(),
                    expires_at: u64::MAX,
                }),
                ..PendingPlans::default()
            });
            let mut request = SubmitRequest::text(text, "once");
            let taken = plans::take_submit_plan(&pending, &mut request, selection);
            if spent {
                assert_eq!(taken, Ok(Some("submit-plan".to_owned())), "{name}");
            } else {
                let error: OpsError = taken.expect_err(name);
                assert!(
                    error.message.contains("fresh plan"),
                    "{name}: {}",
                    error.message
                );
            }
        }
    }

    #[test]
    fn a_completed_cancel_or_wake_spent_its_approved_plan() {
        let cancelled = Cancelled {
            schema: "1".to_owned(),
            ok: true,
            cancelled: Vec::new(),
            summary: CancelSummary {
                total: 0,
                not_stopped: 0,
            },
            unreachable: Vec::new(),
        };
        let woken = Woken {
            schema: "1".to_owned(),
            ok: true,
            sent: Vec::new(),
            relayed: Vec::new(),
            summary: Summary::default(),
        };
        let rows = [
            (
                "cancel",
                BrowserAnswer::Cancel {
                    result: Ok(Gated::Completed(cancelled)),
                },
                true,
            ),
            (
                "cancel plan",
                BrowserAnswer::Cancel {
                    result: Ok(Gated::Plan(plan("c", None, CancelRequest::new("job-1")))),
                },
                false,
            ),
            (
                "wake",
                BrowserAnswer::Wake {
                    result: Ok(Gated::Completed(woken)),
                },
                true,
            ),
            (
                "wake failure",
                BrowserAnswer::Wake {
                    result: Err(OpsError::refused("no")),
                },
                false,
            ),
            (
                "wake plan",
                BrowserAnswer::Wake {
                    result: Ok(Gated::Plan(plan("w", None, WakeRequest::new("edge")))),
                },
                false,
            ),
        ];
        for (name, answer, completed) in rows {
            assert_eq!(
                plans::answer_mutation_completed(&answer),
                completed,
                "{name}"
            );
            // A completed mutation consumed its token server-side; revoking
            // it again would only report a spurious failure.
            assert_eq!(
                plans::approved_plan_needs_revoke(&answer),
                !completed,
                "{name}"
            );
        }
    }
}
