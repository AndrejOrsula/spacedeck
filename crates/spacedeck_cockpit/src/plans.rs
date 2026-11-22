//! Server-issued plans: which ones the browser holds, spends and revokes.

use std::cell::RefCell;

use spacedeck_tui::App;

use crate::execute::BrowserAnswer;
use crate::requests::SelectionSnapshot;
use crate::{execute, frame};
use spacedeck_tui::app::OverlayKind;
use spacedeck_tui::ops::{
    CancelRequest, Gated, ManifestInput, OpsError, ResumeRequest, RunAnswer, SubmitRequest,
    SyncRequest, WakeRequest, WatchSpec, WatchStartAnswer, WatchStartRequest,
};

pub(super) fn pending_has_token(pending: &PendingPlans, token: &str) -> bool {
    let has = |plan: &Option<PendingPlan>| match plan {
        Some(PendingPlan::Run { token: value, .. }) => value == token,
        Some(PendingPlan::Sync { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Submit { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Resume { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Watch { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Cancel { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Wake { request, .. }) => request.plan_token.as_deref() == Some(token),
        None => false,
    };
    has(&pending.run)
        || has(&pending.sync)
        || has(&pending.submit)
        || has(&pending.resume)
        || has(&pending.watch)
        || has(&pending.cancel)
        || has(&pending.wake)
}

pub(super) fn held_plan_tokens(app: &App, pending: &PendingPlans) -> Vec<String> {
    let mut tokens = Vec::new();
    if let Some(token) = &app.submit_plan_token {
        tokens.push(token.clone());
    }
    if let Some(token) = app
        .confirmation
        .as_ref()
        .and_then(|confirmation| confirmation.plan_token.as_ref())
    {
        tokens.push(token.clone());
    }
    if let Some(plan) = &app.pending_plan {
        let token = match plan {
            spacedeck_tui::PendingPlan::Submit(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Resume(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Sync(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Cancel(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Wake(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Watch(request) => request.plan_token.as_ref(),
        };
        if let Some(token) = token {
            tokens.push(token.clone());
        }
    }
    for plan in [
        &pending.run,
        &pending.sync,
        &pending.submit,
        &pending.resume,
        &pending.watch,
        &pending.cancel,
        &pending.wake,
    ] {
        let token = match plan {
            Some(PendingPlan::Run { token, .. }) => Some(token.clone()),
            Some(PendingPlan::Sync { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Submit { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Resume { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Watch { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Cancel { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Wake { request, .. }) => request.plan_token.clone(),
            None => None,
        };
        if let Some(token) = token {
            tokens.push(token);
        }
    }
    tokens.sort();
    tokens.dedup();
    tokens
}

pub(super) fn answer_plan_token(answer: &BrowserAnswer) -> Option<String> {
    match answer {
        BrowserAnswer::Run {
            result: Ok(RunAnswer::NeedsConfirmation { token, .. }),
            ..
        } => Some(token.clone()),
        BrowserAnswer::Sync {
            result: Ok(Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        BrowserAnswer::Submit {
            result: Ok(Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        BrowserAnswer::Resume {
            result: Ok(Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        BrowserAnswer::Cancel {
            result: Ok(Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        BrowserAnswer::Wake {
            result: Ok(Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        BrowserAnswer::WatchStart {
            result: Ok(WatchStartAnswer::Planned { plan_token, .. }),
            ..
        } => Some(plan_token.clone()),
        _ => None,
    }
}

/// A server-issued plan retained only until its matching confirmation is sent.
///
/// The request contains the one-shot token and the exact text or host-set
/// selection it authorised. A later key press cannot accidentally spend a plan
/// on a different row or a changed browser manifest.
#[derive(Clone)]
pub(super) enum PendingPlan {
    Run {
        host_set: String,
        command: Vec<String>,
        cwd: Option<String>,
        env: Vec<String>,
        token: String,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Sync {
        request: SyncRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Submit {
        request: SubmitRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Resume {
        request: ResumeRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Watch {
        request: WatchStartRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Cancel {
        request: CancelRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Wake {
        request: WakeRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
}

#[derive(Default)]
pub(super) struct PendingPlans {
    pub(super) run: Option<PendingPlan>,
    pub(super) sync: Option<PendingPlan>,
    pub(super) submit: Option<PendingPlan>,
    pub(super) resume: Option<PendingPlan>,
    pub(super) watch: Option<PendingPlan>,
    pub(super) cancel: Option<PendingPlan>,
    pub(super) wake: Option<PendingPlan>,
}

pub(super) fn remember_run_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Run {
        result:
            Ok(RunAnswer::NeedsConfirmation {
                token,
                expires_at,
                summary: _,
            }),
        outcomes: _,
        host_set,
        command,
        cwd,
        env,
    } = answer
    else {
        return;
    };
    pending.run = Some(PendingPlan::Run {
        host_set: host_set.clone(),
        command: command.clone(),
        cwd: cwd.clone(),
        env: env.clone(),
        token: token.clone(),
        selection: selection.clone(),
        expires_at: *expires_at,
    });
}

pub(super) fn remember_sync_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Sync {
        result: Ok(Gated::Plan(plan)),
        ..
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.sync = Some(PendingPlan::Sync {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

pub(super) fn remember_submit_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    pending.submit = None;
    let BrowserAnswer::Submit {
        result: Ok(Gated::Plan(plan)),
        ..
    } = answer
    else {
        return;
    };
    if plan.request.run_id.is_none() || plan.run_id.as_deref() != plan.request.run_id.as_deref() {
        return;
    }
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.submit = Some(PendingPlan::Submit {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

pub(super) fn remember_resume_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    pending.resume = None;
    let BrowserAnswer::Resume {
        result: Ok(Gated::Plan(plan)),
        ..
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    // A successful coordinated preview must pin the run discovered by the
    // server. Keeping an unresolved name-only request here would let a later
    // confirmation bind to a different run after the catalog changes.
    if request.run_id.is_none() || plan.run_id.as_deref() != request.run_id.as_deref() {
        return;
    }
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.resume = Some(PendingPlan::Resume {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

pub(super) fn remember_watch_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    pending.watch = None;
    let BrowserAnswer::WatchStart {
        request: requested,
        result:
            Ok(WatchStartAnswer::Planned {
                plan_token,
                expires_at,
                request,
                ..
            }),
        ..
    } = answer
    else {
        return;
    };
    if requested.spec.kind() != request.spec.kind() {
        return;
    }
    let mut request = request.clone();
    if let WatchSpec::Gang(spec) = &request.spec {
        let Some(snapshot) = request.snapshot.as_ref() else {
            return;
        };
        if execute::validate_gang_watch_snapshot(spec, snapshot, None).is_err() {
            return;
        }
        if let WatchSpec::Gang(requested) = &requested.spec
            && requested.run_id.is_some()
            && requested.run_id != spec.run_id
        {
            return;
        }
    }
    request.plan_only = false;
    request.plan_token = Some(plan_token.clone());
    pending.watch = Some(PendingPlan::Watch {
        request,
        selection: selection.clone(),
        expires_at: *expires_at,
    });
}

pub(super) fn remember_cancel_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Cancel {
        result: Ok(Gated::Plan(plan)),
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.cancel = Some(PendingPlan::Cancel {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

pub(super) fn remember_wake_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Wake {
        result: Ok(Gated::Plan(plan)),
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.wake = Some(PendingPlan::Wake {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

fn plan_is_live(expires_at: u64) -> bool {
    frame::wall_clock_ms().is_none_or(|now| now / 1_000 < expires_at)
}

pub(super) fn take_run_plan(
    pending: &RefCell<PendingPlans>,
    host_set: &str,
    command: &[String],
    cwd: Option<&str>,
    env: &[String],
    token: &str,
    selection: &SelectionSnapshot,
) -> Result<(), OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Run {
        host_set: planned_hosts,
        command: planned_command,
        cwd: planned_cwd,
        env: planned_env,
        token: planned_token,
        selection: planned_selection,
        expires_at,
    }) = plans.run.take()
    else {
        return Err(stale_plan_error("run"));
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned_hosts == host_set
        && planned_command == command
        && planned_cwd.as_deref() == cwd
        && planned_env == env
        && planned_token == token
        && plan_is_live(expires_at)
    {
        Ok(())
    } else {
        Err(stale_plan_error("run"))
    }
}

pub(super) fn take_sync_plan(
    pending: &RefCell<PendingPlans>,
    request: &SyncRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Sync {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.sync.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.profile == request.profile
        && planned.on == request.on
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("sync"))
    }
}

/// Returns whether two submit requests carry matching inline manifest text.
fn same_submit_manifest(expected: &ManifestInput, actual: &ManifestInput) -> bool {
    matches!(
        (expected, actual),
        (ManifestInput::Text(expected), ManifestInput::Text(actual)) if expected == actual
    )
}

/// Returns whether a stored submit plan still matches the current selection and request.
fn submit_plan_matches(
    planned: &SubmitRequest,
    request: &SubmitRequest,
    planned_selection: &SelectionSnapshot,
    selection: &SelectionSnapshot,
    expires_at: u64,
) -> bool {
    plan_selection_matches(planned_selection, selection)
        && same_submit_manifest(&planned.manifest, &request.manifest)
        && planned.run_id.is_some()
        && planned.idempotency_token == request.idempotency_token
        && planned.on == request.on
        && planned.drain == request.drain
        && plan_is_live(expires_at)
}

pub(super) fn take_submit_plan(
    pending: &RefCell<PendingPlans>,
    request: &mut SubmitRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Submit {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.submit.take()
    else {
        return Ok(None);
    };
    if submit_plan_matches(&planned, request, &planned_selection, selection, expires_at) {
        // The plan response resolves the durable run ID. Carry that canonical
        // identity with its token on approval; the idempotency token alone is
        // not enough for the browser's private approval state.
        request.run_id = planned.run_id;
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("submit"))
    }
}

pub(super) fn take_resume_plan(
    pending: &RefCell<PendingPlans>,
    request: &ResumeRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Resume {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.resume.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.manifest_id == request.manifest_id
        && planned.run_id == request.run_id
        && planned.on == request.on
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("resume"))
    }
}

pub(super) fn take_cancel_plan(
    pending: &RefCell<PendingPlans>,
    request: &CancelRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Cancel {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.cancel.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.job == request.job
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("cancel"))
    }
}

pub(super) fn take_wake_plan(
    pending: &RefCell<PendingPlans>,
    request: &WakeRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Wake {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.wake.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.host == request.host
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("wake"))
    }
}

/// A plan may move through the shared modal states between preview and `y`.
/// Those transient overlay/input markers do not change the approved request;
/// every operation-specific field remains part of the comparison below.
fn plan_selection_matches(planned: &SelectionSnapshot, current: &SelectionSnapshot) -> bool {
    let mut planned = planned.clone();
    let mut current = current.clone();
    planned.input = None;
    planned.overlay = OverlayKind::None;
    // A watch plan records the browser's private identity in its request. The
    // answer installs that identity in App before the confirmation is shown,
    // so it is expected to differ from the pre-plan snapshot. Compare it in
    // `take_watch_plan` with the canonical request instead.
    planned.watch_control_id = None;
    current.watch_control_id = None;
    current.input = None;
    current.overlay = OverlayKind::None;
    planned == current
}

pub(super) fn take_watch_plan(
    pending: &RefCell<PendingPlans>,
    request: &WatchStartRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<WatchStartRequest>, OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Watch {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.watch.take()
    else {
        return Ok(None);
    };
    let mut effective = planned.clone();
    effective.plan_only = false;
    effective.plan_token.clone_from(&planned.plan_token);
    if plan_selection_matches(&planned_selection, selection)
        && planned.control_id == request.control_id
        && planned.spec == request.spec
        && plan_is_live(expires_at)
    {
        Ok(Some(effective))
    } else {
        Err(stale_plan_error("watch"))
    }
}

pub(super) fn stale_plan_error(action: &str) -> OpsError {
    OpsError::refused(format!(
        "the {action} confirmation no longer matches the selected request; request a fresh plan"
    ))
}

/// Returns whether a gated-plan browser answer completed its mutation.
fn gated_mutation_completed(answer: &BrowserAnswer) -> Option<bool> {
    match answer {
        BrowserAnswer::Cancel { result, .. } => Some(matches!(result, Ok(Gated::Completed(_)))),
        BrowserAnswer::Wake { result, .. } => Some(matches!(result, Ok(Gated::Completed(_)))),
        BrowserAnswer::Sync { result, .. } => Some(matches!(result, Ok(Gated::Completed(_)))),
        BrowserAnswer::Submit { result, .. } => Some(matches!(result, Ok(Gated::Completed(_)))),
        BrowserAnswer::Resume { result, .. } => Some(matches!(result, Ok(Gated::Completed(_)))),
        _ => None,
    }
}

pub(super) fn answer_mutation_completed(answer: &BrowserAnswer) -> bool {
    if let Some(completed) = gated_mutation_completed(answer) {
        return completed;
    }
    match answer {
        BrowserAnswer::Run { result, .. } => matches!(result, Ok(RunAnswer::Rows(_))),
        BrowserAnswer::WatchStart { result, .. } => {
            matches!(result, Ok(WatchStartAnswer::Started(_)))
        }
        BrowserAnswer::WatchStop(result) => result.is_ok(),
        BrowserAnswer::RevokePlan { result, .. } => result.is_ok(),
        _ => false,
    }
}

/// An approved token is consumed only when the gated mutation completed. A
/// replacement plan means the old approval was refused and the new one remains
/// held by the answer.
pub(super) fn approved_plan_needs_revoke(answer: &BrowserAnswer) -> bool {
    !answer_mutation_completed(answer) || answer_plan_token(answer).is_some()
}

pub(super) fn plan_tokens_to_revoke(
    mut to_revoke: Vec<String>,
    approved_token: Option<String>,
    approved_needs_revoke: bool,
    returned_plan: Option<String>,
) -> Vec<String> {
    let revoke_approved = approved_token.is_some() && approved_needs_revoke;
    // A successful approved operation consumed its token server-side; exclude
    // it from orphan cleanup, which otherwise sees its cleared pending plan.
    if !revoke_approved && let Some(token) = &approved_token {
        to_revoke.retain(|held| held != token);
    }
    if let Some(token) = returned_plan {
        to_revoke.push(token);
    }
    if revoke_approved && let Some(token) = approved_token {
        to_revoke.push(token);
    }
    to_revoke.sort();
    to_revoke.dedup();
    to_revoke
}

/// A browser run's private values are no longer useful after its final answer,
/// including a typed refusal. A held plan is the one exception: its exact
/// request remains until confirmation or dismissal.
pub(super) fn run_private_completed(answer: &BrowserAnswer) -> bool {
    matches!(
        answer,
        BrowserAnswer::Run {
            result: Ok(RunAnswer::Rows(_)) | Err(_),
            ..
        }
    )
}

/// The working directory and environment variables from a completed browser run.
pub(super) struct CompletedRunFields<'a> {
    /// The working directory supplied to the run, if any.
    pub(super) cwd: Option<&'a str>,
    /// The environment variable assignments supplied to the run.
    pub(super) env: &'a [String],
}

pub(super) fn completed_run_fields(answer: &BrowserAnswer) -> Option<CompletedRunFields<'_>> {
    let BrowserAnswer::Run {
        result: _,
        cwd,
        env,
        ..
    } = answer
    else {
        return None;
    };
    run_private_completed(answer).then_some(CompletedRunFields {
        cwd: cwd.as_deref(),
        env: env.as_slice(),
    })
}
