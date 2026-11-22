//! What both cockpits say about an answer, in one place.
//!
//! The terminal and the browser cockpits are two access paths to one set of
//! semantics. Status formatting used to live twice — once behind the
//! terminal's `native` gate and once in the browser — and the copies drifted:
//! the browser's cancel line dropped the hosts that could not be asked
//! and its wake line counted local packets only. Everything here
//! is target-independent: no tokio, no crossterm, no clock of its own. A face
//! that needs time passes its own milliseconds in.

use std::collections::BTreeMap;

use crate::app::{App, View};
use crate::ops;
use crate::ops::{
    Cancelled, ResumeAnswer, ResumeLivenessError, SubmitAnswer, WatchLifecycle, Woken,
};

/// When each view last had a good answer, so a failure can say how old what
/// is on screen is.
///
/// A refresh that fails leaves the previous rows up, on purpose. Without a
/// timestamp those rows look current, and an operator reading a job as
/// `running` off a table that stopped updating ten minutes ago is being
/// misled by the cockpit's own restraint. Each face supplies milliseconds
/// from its own monotonic clock — the terminal's `Instant`, the browser's
/// `performance.now()` — so the rule is shared and the clock is not.
#[derive(Debug, Default)]
pub struct Freshness {
    good: BTreeMap<View, u64>,
}

impl Freshness {
    /// Records that `view` had a good answer at `now_ms`.
    pub fn mark(&mut self, view: View, now_ms: u64) {
        self.good.insert(view, now_ms);
    }

    /// The failure message, with the age of what is still on screen: the
    /// error alone when `view` never had a good answer.
    #[must_use]
    pub fn stale(&self, view: View, error: String, now_ms: u64) -> String {
        match self.good.get(&view) {
            Some(at) => format!(
                "{error} — showing data from {}s ago",
                now_ms.saturating_sub(*at) / 1000
            ),
            None => error,
        }
    }
}

/// The status line for a submit's answer: a replay says it was already
/// applied, a placement counts jobs, running and unplaced, and the server's
/// note (drain warnings included) follows. The run id leads when there is one.
#[must_use]
pub fn submit_status(answer: &SubmitAnswer) -> String {
    let (status, run_id) = match answer {
        SubmitAnswer::Already(answer) => (
            format!(
                "submit {} already applied: {}",
                answer.manifest_id, answer.note
            ),
            answer.run_id.as_deref(),
        ),
        SubmitAnswer::Placed(answer) => (
            format!(
                "submit {}: {} job(s), {} running, {} unplaced{}",
                answer.manifest_id,
                answer.total,
                answer.running.len(),
                answer.unplaced.len(),
                if answer.note.is_empty() {
                    String::new()
                } else {
                    format!(" — {}", answer.note)
                }
            ),
            answer.run_id.as_deref(),
        ),
    };
    prepend_run_identity(status, run_id)
}

/// The status line for a resume's answer, preview or placement, with the
/// run id first and any liveness errors last.
#[must_use]
pub fn resume_status(answer: &ResumeAnswer) -> String {
    let (status, run_id, errors) = match answer {
        ResumeAnswer::Preview(answer) => (
            format!(
                "resume {}: {} remaining, {} already placed",
                answer.manifest_id, answer.remaining, answer.already_placed
            ),
            answer.run_id.as_deref(),
            &answer.liveness_errors,
        ),
        ResumeAnswer::Placed(answer) => (
            format!(
                "resume {}: {} remaining, {} running, {} unplaced{}",
                answer.manifest_id,
                answer.remaining,
                answer.running.len(),
                answer.unplaced.len(),
                if answer.note.is_empty() {
                    String::new()
                } else {
                    format!(" — {}", answer.note)
                }
            ),
            answer.run_id.as_deref(),
            &answer.liveness_errors,
        ),
    };
    append_resume_liveness(prepend_run_identity(status, run_id), errors)
}

fn prepend_run_identity(mut status: String, run_id: Option<&str>) -> String {
    if let Some(run_id) = run_id {
        status.insert_str(0, &format!("run-id {run_id}; "));
    }
    status
}

fn append_resume_liveness(mut status: String, errors: &[ResumeLivenessError]) -> String {
    if let Some(detail) = ops::resume_liveness_detail(errors) {
        status.push_str("; liveness error ");
        status.push_str(&detail);
    }
    status
}

/// A watch lifecycle as the word both cockpits print.
#[must_use]
pub fn watch_lifecycle_text(lifecycle: WatchLifecycle) -> &'static str {
    match lifecycle {
        WatchLifecycle::Starting => "starting",
        WatchLifecycle::Running => "running",
        WatchLifecycle::Detached => "detached",
        WatchLifecycle::Unsupervised => "unsupervised",
        WatchLifecycle::Stopping => "stopping",
        WatchLifecycle::Completed => "completed",
        WatchLifecycle::Failed => "failed",
        WatchLifecycle::Cancelled => "cancelled",
        WatchLifecycle::Expired => "expired",
    }
}

/// The status line for a cancel's answer.
///
/// Stopped out of asked, then what was not confirmed stopped and which hosts
/// could not be asked: a partial cancel never reads as a complete
/// one, in either cockpit.
#[must_use]
pub fn cancel_status(answer: &Cancelled) -> String {
    use std::fmt::Write as _;
    let summary = &answer.summary;
    // Stopped out of asked, not "signalled": every row was counted as
    // signalled, the failed and indeterminate ones included.
    let mut status = format!(
        "cancel: {}/{} job(s) stopped",
        summary.total.saturating_sub(summary.not_stopped),
        summary.total
    );
    if summary.not_stopped > 0 {
        let _ = write!(
            status,
            "; {} job(s) not confirmed stopped",
            summary.not_stopped
        );
    }
    if !answer.unreachable.is_empty() {
        // A partial cancel must not read as a complete one. The hosts
        // that could not be asked are named, because the jobs there are the
        // ones still running.
        let hosts: Vec<&str> = answer
            .unreachable
            .iter()
            .map(|row| row.host.as_str())
            .collect();
        let _ = write!(
            status,
            "; {} host(s) could not be asked ({}), job(s) there may still be running",
            hosts.len(),
            hosts.join(", ")
        );
    }
    if !answer.ok && summary.not_stopped == 0 && answer.unreachable.is_empty() {
        // A server from before `not_stopped` says only `ok: false`; its
        // verdict is still shown rather than a clean-looking count.
        status.push_str("; some jobs were not confirmed stopped");
    }
    status
}

/// The status line for a wake's answer: local packets and relay outcomes in
/// one count, so a relay-only wake does not read as nothing sent.
#[must_use]
pub fn wake_status(answer: &Woken) -> String {
    let local_total = answer.sent.len();
    let local_sent = answer.sent.iter().filter(|packet| packet.sent).count();
    // The server's summary counts relay outcomes; with no relay it is empty,
    // so using it as the packet denominator renders the impossible "1/0".
    // Keep local packets and relay outcomes visible in one bounded count.
    let sent = local_sent + answer.summary.ok;
    let total = local_total + answer.summary.total;
    if wake_failed(answer) {
        format!("wake: {sent}/{total} packet(s) sent; some failed")
    } else {
        format!("wake: {sent}/{total} packet(s) sent")
    }
}

/// Whether any packet or relay of a wake failed, or the server said so.
fn wake_failed(answer: &Woken) -> bool {
    let failed = answer.sent.iter().filter(|packet| !packet.sent).count()
        + answer.summary.failed
        + answer.summary.unreachable
        + answer.summary.cancelled;
    !answer.ok || failed > 0
}

/// Shows a completed cancel the way both cockpits do: the status line, and the
/// alarm when the cancel was partial, so a partial outcome never looks like a
/// clean success. Each face clears its own plan state first.
pub fn show_cancelled(app: &mut App, answer: &Cancelled) {
    if answer.ok {
        app.status = cancel_status(answer);
    } else {
        app.fail(cancel_status(answer));
    }
}

/// Shows a completed wake the way both cockpits do, with the alarm when a
/// packet or relay failed.
pub fn show_woken(app: &mut App, answer: &Woken) {
    if wake_failed(answer) {
        app.fail(wake_status(answer));
    } else {
        app.status = wake_status(answer);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::Woken;
    use spacedeck::contract::Summary;

    /// A view that never had a good answer says only what failed; one that
    /// did says how old the rows still on screen are, in whole seconds of the
    /// face's own clock.
    #[test]
    fn freshness_reports_the_age_of_the_rows_still_on_screen() {
        let mut fresh = Freshness::default();
        assert_eq!(
            fresh.stale(View::Jobs, "refused".to_owned(), 9_000),
            "refused"
        );
        fresh.mark(View::Jobs, 1_000);
        assert_eq!(
            fresh.stale(View::Jobs, "refused".to_owned(), 12_999),
            "refused — showing data from 11s ago"
        );
        // Another view's good answer says nothing about this one.
        assert_eq!(
            fresh.stale(View::Fleet, "refused".to_owned(), 12_999),
            "refused"
        );
        // A clock that reads earlier than the mark cannot underflow.
        assert_eq!(
            fresh.stale(View::Jobs, "refused".to_owned(), 0),
            "refused — showing data from 0s ago"
        );
    }

    /// A relay-only wake sends no local packet; the relay's outcomes
    /// are what was sent, and the line counts them.
    #[test]
    fn a_relay_only_wake_counts_the_relay_outcomes() {
        let answer = Woken {
            schema: "spacedeck.wake.v1".to_owned(),
            ok: true,
            sent: Vec::new(),
            relayed: Vec::new(),
            summary: Summary {
                total: 2,
                ok: 2,
                failed: 0,
                unreachable: 0,
                cancelled: 0,
            },
        };
        assert_eq!(wake_status(&answer), "wake: 2/2 packet(s) sent");
    }

    /// Each watch lifecycle has its own word, the one both cockpits print on
    /// the status line and in the sync list.
    #[test]
    fn every_watch_lifecycle_has_its_own_word() {
        let words = [
            (WatchLifecycle::Starting, "starting"),
            (WatchLifecycle::Running, "running"),
            (WatchLifecycle::Detached, "detached"),
            (WatchLifecycle::Unsupervised, "unsupervised"),
            (WatchLifecycle::Stopping, "stopping"),
            (WatchLifecycle::Completed, "completed"),
            (WatchLifecycle::Failed, "failed"),
            (WatchLifecycle::Cancelled, "cancelled"),
            (WatchLifecycle::Expired, "expired"),
        ];
        for (lifecycle, word) in words {
            assert_eq!(watch_lifecycle_text(lifecycle), word);
        }
    }
}
