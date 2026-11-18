//! The seam between what the cockpit draws and where the data comes from.
//!
//! The TUI holds no fleet logic of its own. It asks a [`FleetOps`] for
//! snapshots and issues, and renders whatever it gets — which is what lets the
//! same view code run in two places that cannot share a transport.
//!
//! # Why this trait exists rather than a direct call
//!
//! `spacedeck_core`'s transport is russh over tokio, which does not build for
//! `wasm32-unknown-unknown`. Under WASM the core supplies *types* only — that is
//! exactly what the `system` feature gate buys — and the cockpit's data source
//! becomes the REST/WS API instead of an SSH session. Two implementations, one
//! trait, one view layer.
//!
//! The seam is also what makes the views testable: every test in this crate
//! renders against a canned implementation, with no host and no terminal.

mod canned;
mod fleet_ops;
mod rows;
mod types;

pub use canned::CannedOps;
pub use fleet_ops::{
    FleetOps, GangWatchMember, GangWatchSnapshot, GangWatchSpec, OpsError, OpsErrorKind,
    SyncWatchSpec, WATCH_ACTIVE_HARD_CAP, WATCH_LEASE_SECS, WatchControlId, WatchControlRequest,
    WatchEvent, WatchEventLog, WatchHeartbeat, WatchKind, WatchLifecycle, WatchPolicy, WatchSpec,
    WatchStartAnswer, WatchStartRequest, WatchStarted, WatchState, WatchStatus, WatchStopped,
};
pub(crate) use fleet_ops::{jobs_without_diagnostics, sessions_without_diagnostics};
pub use rows::gpu_process_rows;
pub use types::{
    AlreadySubmitted, CancelAnswer, CancelRequest, CancelSummary, CancelUnreachable, Cancelled,
    CancelledJob, CapacityRow, CheckRow, ConfigHostRow, Counted, FinishedJob, Gated, HistoryRow,
    IDLE_WINDOW_MS, JobDetail, JobListing, JobRow, LedgerRow, Listing, LiveRun, LogChunk,
    MAX_NOTE_WARNINGS, ManifestInput, NOTE_WARNING_SEPARATOR, OpsFuture, Plan, PlanRow,
    ResumeAnswer, ResumeLivenessError, ResumePreview, ResumeRequest, ResumeResponse, ResumeResult,
    Resumed, RunAnswer, RunRow, RunningJob, SessionListing, SessionRow, SetRow, SubmitAnswer,
    SubmitRequest, SubmitResponse, SubmitResult, Submitted, SyncAnswer, SyncRequest, SyncResponse,
    SyncResult, SyncRow, SyncSummary, Synced, Threadsafe, Trends, UnplacedJob, WakeAnswer,
    WakeRequest, WakeSent, Woken, name_unanswered, note_warnings, note_with_warnings,
    resume_liveness_detail,
};

#[cfg(feature = "native")]
mod native;

#[cfg(feature = "native")]
pub use native::NativeOps;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use spacedeck::job::JobStatus;
    use spacedeck::telemetry::{GpuProcess, HostSample};

    #[test]
    fn note_warnings_round_trip_and_stay_absent_without_any() {
        let note = "watch the Jobs tab for live status".to_owned();
        assert_eq!(super::note_with_warnings(note.clone(), &[]), note);
        assert_eq!(super::note_warnings(&note), None);
        let warned =
            super::note_with_warnings(note, &["first on a".to_owned(), "second on b".to_owned()]);
        assert_eq!(
            warned,
            "watch the Jobs tab for live status; warning: first on a; warning: second on b"
        );
        assert_eq!(
            super::note_warnings(&warned),
            Some("warning: first on a; warning: second on b")
        );
    }

    /// The methods `FleetOps` defaults to a refusal, and the backends that
    /// answer them for real.
    ///
    /// The audit's finding was that a defaulted method drifts without the
    /// compiler noticing: add one, implement it in the native backend, forget
    /// the HTTP one, and the cockpit silently says "not available from this
    /// backend" forever. Requiring all of them is the wrong fix — the two
    /// backends have genuinely different reach, and stubs nobody reads are
    /// worse than a refusal that is read. So the census is written down, and
    /// changing it is a deliberate edit rather than an omission.
    const DEFAULTED: &[&str] = &[
        "free_slots",
        "ping",
        "host_detail",
        "job_detail",
        "sessions",
        "peek",
        "history",
        "submit",
        "resume",
        "sync",
        "watch_start",
        "watch_heartbeat",
        "watch_status",
        "watch_stop",
        "wake",
        "idle_gpus",
        "ledger",
        "checks",
        "plans",
        "revoke_plan",
        "propose_host",
    ];

    /// What the HTTP backend deliberately leaves refused, and why.
    ///
    /// Proposing a host reads the operator's own `~/.ssh/config`, which is a
    /// file on the machine holding the keys and not on the one holding the
    /// browser.
    const HTTP_LEAVES_REFUSED: &[&str] = &["propose_host"];

    /// The trait's own text, read as text.
    ///
    /// A test in the style of the server's route census: the source is the
    /// only place the defaults exist, so the source is what is read.
    fn defaulted_in_source() -> Vec<String> {
        let source = include_str!("ops/fleet_ops.rs");
        let trait_start = source
            .find("pub trait FleetOps")
            .expect("the trait is in its private leaf");
        let trait_end = source[trait_start..].find("\n}\n").expect("the trait ends") + trait_start;
        source[trait_start..trait_end]
            .split("\n    fn ")
            .skip(1)
            .filter(|method| {
                method.contains("OpsError::unsupported(")
                    // Explicit browser values are a separate capability. The
                    // native backend deliberately keeps the name-only path,
                    // so these defaults are not part of its refusal census.
                    && !method.starts_with("run_with_explicit_environment")
                    && !method.starts_with("confirm_run_with_explicit_environment")
            })
            .map(|method| {
                method
                    .split(['<', '('])
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .to_owned()
            })
            .collect()
    }

    #[cfg(feature = "native")]
    async fn watch_refusals(ops: &dyn super::FleetOps) -> Vec<(&'static str, super::OpsError)> {
        vec![
            (
                "watch_start",
                ops.watch_start(&super::WatchStartRequest {
                    control_id: super::WatchControlId::try_new("control-id-12345678")
                        .expect("control id"),
                    spec: super::WatchSpec::Sync(super::SyncWatchSpec {
                        profile: "p".to_owned(),
                        on: None,
                    }),
                    plan_only: false,
                    plan_token: None,
                    snapshot: None,
                })
                .await
                .expect_err("refused"),
            ),
            (
                "watch_heartbeat",
                ops.watch_heartbeat(
                    &super::WatchControlRequest::new(
                        "operation",
                        super::WatchControlId::try_new("control-id-12345678").expect("control id"),
                    )
                    .expect("control request"),
                )
                .await
                .expect_err("refused"),
            ),
            (
                "watch_status",
                ops.watch_status(
                    &super::WatchControlRequest::new(
                        "operation",
                        super::WatchControlId::try_new("control-id-12345678").expect("control id"),
                    )
                    .expect("control request"),
                )
                .await
                .expect_err("refused"),
            ),
            (
                "watch_stop",
                ops.watch_stop(
                    &super::WatchControlRequest::new(
                        "operation",
                        super::WatchControlId::try_new("control-id-12345678").expect("control id"),
                    )
                    .expect("control request"),
                )
                .await
                .expect_err("refused"),
            ),
        ]
    }

    /// Every refusal a backend gives for something it cannot do, checked as a
    /// contract rather than as a sentence.
    ///
    /// The `Transport` conformance suite's shape: one function that any
    /// implementation can be run through, so a second backend inherits the
    /// checks instead of restating them.
    #[cfg(feature = "native")]
    async fn conformance_a_refusal_is_typed_as_one(ops: &dyn super::FleetOps) {
        let mut refusals: Vec<(&str, super::OpsError)> = vec![
            ("free_slots", ops.free_slots().await.expect_err("refused")),
            ("ping", ops.ping("h").await.expect_err("refused")),
            (
                "host_detail",
                ops.host_detail("h").await.expect_err("refused"),
            ),
            (
                "job_detail",
                ops.job_detail("j").await.expect_err("refused"),
            ),
            ("sessions", ops.sessions().await.expect_err("refused")),
            ("peek", ops.peek("h", "s").await.expect_err("refused")),
            ("history", ops.history().await.expect_err("refused")),
            (
                "submit",
                ops.submit(&super::SubmitRequest::text("m", "t"))
                    .await
                    .expect_err("refused"),
            ),
            (
                "resume",
                ops.resume(&super::ResumeRequest::new("m"))
                    .await
                    .expect_err("refused"),
            ),
            (
                "sync",
                ops.sync(&super::SyncRequest::new("p"))
                    .await
                    .expect_err("refused"),
            ),
            (
                "wake",
                ops.wake(&super::WakeRequest::new("h"))
                    .await
                    .expect_err("refused"),
            ),
            ("idle_gpus", ops.idle_gpus().await.expect_err("refused")),
            ("ledger", ops.ledger().await.expect_err("refused")),
            ("checks", ops.checks().await.expect_err("refused")),
            ("plans", ops.plans().await.expect_err("refused")),
            (
                "revoke_plan",
                ops.revoke_plan("tok").await.expect_err("refused"),
            ),
            (
                "propose_host",
                ops.propose_host("a").await.expect_err("refused"),
            ),
        ];
        refusals.extend(watch_refusals(ops).await);
        assert_eq!(refusals.len(), DEFAULTED.len());
        for (name, error) in refusals {
            assert_eq!(
                error.kind,
                super::OpsErrorKind::Unsupported,
                "{name}: a backend that cannot do a thing says so as Unsupported"
            );
            assert!(
                !error.retryable,
                "{name}: asking a backend twice for something it cannot do is still no"
            );
            assert!(
                !error.message.is_empty(),
                "{name}: a refusal a person cannot read is not a refusal"
            );
        }
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn a_backend_that_takes_the_defaults_refuses_in_one_voice() {
        conformance_a_refusal_is_typed_as_one(&super::CannedOps::default()).await;
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn canned_failure_refuses_logs_wake_and_cancel() {
        use super::FleetOps as _;
        let ops = super::CannedOps {
            plans_wakes: true,
            failure: Some("fixture unavailable".to_owned()),
            ..super::CannedOps::default()
        };
        let results = [
            ("logs", ops.logs("job", 0, false).await.map(|_| ())),
            (
                "wake",
                ops.wake(&super::WakeRequest::new("host")).await.map(|_| ()),
            ),
            (
                "cancel",
                ops.cancel(&super::CancelRequest::new("job"))
                    .await
                    .map(|_| ()),
            ),
        ];
        for (verb, result) in results {
            assert!(
                matches!(result, Err(ref error) if error.message == "fixture unavailable"),
                "{verb} must return configured failure: {result:?}"
            );
        }
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn canned_logs_resume_mid_character_without_panicking() {
        // Offsets are bytes, and a byte offset can land inside a multi-byte
        // character; slicing there panicked. The canned backend skips forward
        // to the next character rather than answer half of one.
        use super::FleetOps as _;
        let mut ops = super::CannedOps::default();
        ops.logs.insert("job".to_owned(), "λx".to_owned());
        let len = "λx".len() as u64;
        let mid = ops.logs("job", 1, false).await.unwrap();
        assert_eq!(mid.text, "x");
        assert_eq!(mid.next_offset, len);
        assert_eq!(ops.logs("job", 0, false).await.unwrap().text, "λx");
        assert_eq!(ops.logs("job", 2, false).await.unwrap().text, "x");
        assert_eq!(ops.logs("job", 99, false).await.unwrap().text, "");
    }

    #[test]
    fn every_defaulted_method_is_in_the_census() {
        assert_eq!(defaulted_in_source(), DEFAULTED);
    }

    #[test]
    fn the_native_backend_answers_every_defaulted_method_for_real() {
        let source = include_str!("ops/native.rs");
        let native = &source[source
            .find("impl FleetOps for NativeOps")
            .expect("the native backend is in its private leaf")..];
        for method in DEFAULTED {
            assert!(
                native.contains(&format!("fn {method}")),
                "the native backend leaves {method} refused, which is not what it is for"
            );
        }
    }

    #[test]
    fn the_http_backend_answers_every_defaulted_method_it_can_reach() {
        let source = include_str!("remote.rs");
        let http = &source[source
            .find("impl FleetOps for HttpOps")
            .expect("the HTTP backend is in that file")..];
        for method in DEFAULTED {
            let implemented = http.contains(&format!("fn {method}"));
            let excused = HTTP_LEAVES_REFUSED.contains(method);
            assert!(
                implemented != excused,
                "{method}: the HTTP backend and HTTP_LEAVES_REFUSED disagree; \
                 implement it or say here why it stays refused"
            );
        }
    }

    #[test]
    fn the_detail_pane_names_who_is_holding_each_card() {
        let sample = HostSample {
            host: "lab01".to_owned(),
            reachable: true,
            gpu_processes: 2,
            processes: vec![
                GpuProcess {
                    gpu: Some(0),
                    pid: 4021,
                    user: Some("kwame".to_owned()),
                    command: "/opt/conda/bin/python".to_owned(),
                    memory_mb: Some(2400),
                },
                // The owner `ps` would not say, which is exactly the case this
                // exists for: another user's process on a shared machine.
                GpuProcess {
                    gpu: Some(1),
                    pid: 991,
                    user: None,
                    command: "python".to_owned(),
                    memory_mb: None,
                },
            ],
            ..HostSample::default()
        };
        let rows = super::gpu_process_rows(&sample);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "gpu 0 pid 4021");
        assert!(rows[0].1.contains("kwame"), "{rows:?}");
        assert!(rows[0].1.contains("2400 MiB"), "{rows:?}");
        assert_eq!(rows[1].0, "gpu 1 pid 991");
        assert!(rows[1].1.starts_with("? ?"), "{rows:?}");
    }

    #[test]
    fn a_host_with_nothing_on_its_cards_adds_no_rows() {
        // What makes this safe to call for every host: a GPU-less machine is a
        // first-class member of the fleet and its detail pane says nothing
        // about GPUs at all.
        let sample = HostSample {
            host: "vps1".to_owned(),
            reachable: true,
            ..HostSample::default()
        };
        assert!(super::gpu_process_rows(&sample).is_empty());
    }

    /// The canned source names the hosts it was given as unpolled and counts
    /// them, as the native and HTTP sources do, so a screen can be
    /// reviewed with a gap in it.
    #[tokio::test]
    async fn canned_jobs_name_and_count_the_hosts_they_could_not_poll() {
        use super::FleetOps as _;

        let nova = super::CancelUnreachable {
            host: "nova".to_owned(),
            error: "could not reach nova: connection refused".to_owned(),
            retryable: true,
        };
        let ops = super::CannedOps {
            jobs: vec![super::JobRow {
                id: "sd-readable".to_owned(),
                run_id: None,
                host: "edge".to_owned(),
                tag: None,
                manifest: None,
                gang: None,
                status: JobStatus::Running,
                liveness_error: None,
            }],
            unreachable_hosts: vec![nova.clone()],
            ..super::CannedOps::default()
        };
        let result = ops.jobs_with_diagnostics(false).await.unwrap();
        assert_eq!(result.listing.rows, ops.jobs);
        assert_eq!(result.listing.unreachable, 1, "{result:?}");
        assert_eq!(result.unreachable_hosts, [nova], "{result:?}");
        assert!(result.retention_warnings.is_empty(), "{result:?}");
        assert_eq!(ops.jobs(true).await.unwrap().unreachable, 1);

        // A failing source fails the listing rather than naming nothing.
        let failing = super::CannedOps {
            failure: Some("canned failure".to_owned()),
            ..ops
        };
        let error = failing.jobs_with_diagnostics(false).await.unwrap_err();
        assert_eq!(error.message, "canned failure");
    }
}
