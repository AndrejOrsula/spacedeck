#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod coordinated_run_tests {
    use super::super::{
        DrainWarnings, coordinated_job_client_error, coordinated_resume_error,
        coordinated_selection_error, parse_run_selector, resume_error, submit_error,
    };
    use serde_json::json;
    use spacedeck::job::JobId;
    use spacedeck::schedule::{self, DrainObserver as _};

    #[test]
    fn drain_warnings_ride_on_the_answer_note_once() {
        let warnings = DrainWarnings::default();
        let warn = |message: &str| warnings.report(message);
        let lost = schedule::JobOutcome {
            index: 0,
            id: spacedeck::job::JobId::mint(),
            host: "edge".to_owned(),
            tag: None,
            status: spacedeck::job::JobStatus::Lost,
            slots: 1,
            placed_at_unix_ms: 0,
        };
        schedule::Recorder::for_manifest("reclaim")
            .reporting_to(&warn)
            .reclaim_failed(
                &lost,
                &spacedeck::jobs::JobClientError::Transport(
                    spacedeck::transport::TransportError::ExecFailed {
                        host: "edge".to_owned(),
                        message: "injected reclaim failure".to_owned(),
                    },
                ),
            );
        let note = warnings.onto_note("placed".to_owned());
        assert_eq!(
            note,
            format!(
                "placed; warning: could not reclaim the leases of lost job {} on edge: \
                 could not execute on edge: injected reclaim failure",
                lost.id
            )
        );
        assert_eq!(warnings.onto_note("again".to_owned()), "again");
        // A ledger that fails once per job does not grow the answer with the run.
        for index in 0..20 {
            warnings.report(&format!("w{index}"));
        }
        let note = warnings.onto_note("placed".to_owned());
        assert_eq!(
            note.matches(DrainWarnings::NOTE_SEPARATOR).count(),
            9,
            "{note}"
        );
        assert!(
            note.ends_with("; warning: w7; warning: 12 more not shown"),
            "{note}"
        );
    }

    #[test]
    fn poisoned_warning_state_is_reported_without_reading_its_contents() {
        let warnings = std::sync::Arc::new(DrainWarnings::default());
        let poisoned = std::sync::Arc::clone(&warnings);
        let joined = std::thread::spawn(move || {
            let mut kept = poisoned.0.lock().unwrap();
            kept.0.push("must not leak".to_owned());
            panic!("poison the drain warning state");
        })
        .join();
        assert!(
            joined.is_err(),
            "the lock must be poisoned by a joined panic"
        );

        let note = warnings.onto_note("placed".to_owned());
        assert_eq!(
            note,
            "placed; warning: drain warning state unavailable (mutex poisoned)"
        );
        assert!(!note.contains("must not leak"));
    }

    fn acknowledged_progress_error() -> spacedeck::jobs::JobClientError {
        spacedeck::jobs::JobClientError::AcknowledgedRunProgress {
            run_id: spacedeck::run::RunId::parse("e".repeat(64)).unwrap(),
            member_id: "member-0".to_owned(),
            job_id: "sd-job-acknowledged".to_owned(),
            host: "worker.example".to_owned(),
            source: Box::new(spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "run progress write failed".to_owned(),
                },
            )),
        }
    }

    fn partial_gang_launch_error() -> spacedeck::jobs::JobClientError {
        spacedeck::jobs::JobClientError::PartialGangLaunch {
            submission_id: "submission-1".to_owned(),
            acknowledged: vec![spacedeck::jobs::GangRankAcknowledgement {
                rank: 0,
                host: "worker.example".to_owned(),
                job_id: JobId::parse("sd-01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
                origin: spacedeck::jobs::SubmitOrigin::Created,
            }],
            source: Box::new(spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "gang progress write failed".to_owned(),
                },
            )),
        }
    }

    #[test]
    fn ambiguous_run_error_lists_selectable_ids() {
        let first = spacedeck::run::RunId::parse("a".repeat(64)).unwrap();
        let second = spacedeck::run::RunId::parse("b".repeat(64)).unwrap();
        let error = coordinated_selection_error(&schedule::ResumeError::AmbiguousRuns {
            name: "sweep".to_owned(),
            run_ids: vec![first, second],
        });
        assert_eq!(error.code, spacedeck::contract::ErrorCode::InvalidArguments);
        let data = error.data.expect("structured run-selection details");
        assert_eq!(data["run_error"]["schema"], "spacedeck/run-error-v1");
        assert_eq!(data["run_error"]["kind"], "ambiguous_run");
        assert_eq!(data["run_error"]["candidate_run_ids"][0], "a".repeat(64));
        assert_eq!(data["run_error"]["candidate_run_ids"][1], "b".repeat(64));
    }

    #[test]
    fn explicit_unknown_run_stays_not_found_and_invalid_selector_is_typed() {
        let run_id = spacedeck::run::RunId::parse("c".repeat(64)).unwrap();
        let error = coordinated_selection_error(&schedule::ResumeError::UnknownRun {
            name: "sweep".to_owned(),
            run_id,
        });
        assert_eq!(error.code, spacedeck::contract::ErrorCode::NotFound);
        assert_eq!(
            error.data.expect("structured unknown run details")["run_error"]["kind"],
            "unknown_run"
        );

        let invalid = parse_run_selector(Some("short")).unwrap_err();
        assert_eq!(
            invalid.code,
            spacedeck::contract::ErrorCode::InvalidArguments
        );
        assert_eq!(
            invalid.data.expect("structured invalid selector details")["run_error"]["kind"],
            "invalid_run_id"
        );
    }

    #[test]
    fn immutable_run_cap_refusal_is_versioned_and_typed() {
        let run_id = spacedeck::run::RunId::parse("d".repeat(64)).unwrap();
        let error = resume_error(&schedule::ResumeError::RunCapIncrease {
            run_id,
            persisted: 2,
            requested: 4,
        });
        assert_eq!(error.code, spacedeck::contract::ErrorCode::InvalidArguments);
        let data = error.data.expect("structured run-cap details");
        assert_eq!(data["run_error"]["schema"], "spacedeck/run-error-v1");
        assert_eq!(data["run_error"]["kind"], "cap_increase_refused");
        assert_eq!(data["run_error"]["persisted_max_parallel"], 2);
        assert_eq!(data["run_error"]["requested_max_parallel"], 4);
    }

    #[test]
    fn coordinated_resume_transport_error_retains_source_host_and_retryability() {
        let error = coordinated_resume_error(schedule::CoordinatedResumeError::Client(
            spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "run catalog is unavailable".to_owned(),
                },
            ),
        ));

        assert_eq!(error.code, spacedeck::contract::ErrorCode::Unreachable);
        let data = error.data.expect("host and retryability details");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], true);
    }

    #[test]
    fn coordinated_resume_acknowledgment_keeps_failure_and_target_context_separate() {
        let error = coordinated_resume_error(schedule::CoordinatedResumeError::Client(
            acknowledged_progress_error(),
        ));

        assert_eq!(error.code, spacedeck::contract::ErrorCode::Unreachable);
        assert!(error.message.contains("target worker.example acknowledged"));
        assert!(error.message.contains("run progress write failed"));
        assert!(error.message.contains("reconcile before retrying"));
        let data = error.data.expect("failure host and non-retryable outcome");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], false);
    }

    #[test]
    fn strict_submit_acknowledgment_retains_failure_and_target_context() {
        let error = submit_error(schedule::SubmitError::Client(acknowledged_progress_error()));

        assert_eq!(error.code, spacedeck::contract::ErrorCode::Unreachable);
        assert!(error.message.contains("target worker.example acknowledged"));
        assert!(error.message.contains("run progress write failed"));
        assert!(error.message.contains("reconcile before retrying"));
        let data = error.data.expect("failure host and non-retryable outcome");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], false);
    }

    #[test]
    fn partial_gang_launch_keeps_source_classification_and_refuses_automatic_retry() {
        let error = submit_error(schedule::SubmitError::Client(partial_gang_launch_error()));

        assert_eq!(error.code, spacedeck::contract::ErrorCode::Unreachable);
        assert!(error.message.contains("rank 0 on worker.example"));
        assert!(error.message.contains("gang progress write failed"));
        let data = error
            .data
            .as_ref()
            .expect("failure host and non-retryable outcome");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], false);

        let rpc = rmcp::ErrorData::from(error);
        assert_eq!(rpc.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        let rpc_data = rpc.data.expect("typed failure details in the RPC envelope");
        assert_eq!(
            rpc_data["code"],
            json!(spacedeck::contract::ErrorCode::Unreachable)
        );
        assert_eq!(rpc_data["host"], "authority.example");
        assert_eq!(rpc_data["retryable"], false);
        assert!(rpc.message.contains("rank 0 on worker.example"));
    }

    #[test]
    fn strict_submit_job_failures_are_rpc_internal_errors_with_details() {
        let direct = rmcp::ErrorData::from(submit_error(schedule::SubmitError::Client(
            spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "run catalog is unavailable".to_owned(),
                },
            ),
        )));
        assert_eq!(direct.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        let direct_data = direct.data.expect("transport failure details");
        assert_eq!(
            direct_data["code"],
            json!(spacedeck::contract::ErrorCode::Unreachable)
        );
        assert_eq!(direct_data["host"], "authority.example");
        assert_eq!(direct_data["retryable"], true);

        let acknowledged = rmcp::ErrorData::from(submit_error(schedule::SubmitError::Client(
            acknowledged_progress_error(),
        )));
        assert_eq!(acknowledged.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        let acknowledged_data = acknowledged.data.expect("acknowledged progress details");
        assert_eq!(
            acknowledged_data["code"],
            json!(spacedeck::contract::ErrorCode::Unreachable)
        );
        assert_eq!(acknowledged_data["host"], "authority.example");
        assert_eq!(acknowledged_data["retryable"], false);
        assert!(
            acknowledged
                .message
                .contains("target worker.example acknowledged")
        );
        assert!(acknowledged.message.contains("reconcile before retrying"));
    }

    /// The submit failures without a dedicated arm keep the shared code: a
    /// token another client is claiming is retryable, and one that belongs to
    /// a different submission is the caller's to change, not a server fault.
    #[test]
    fn other_submit_failures_keep_their_shared_code() {
        let pending = submit_error(schedule::SubmitError::TokenPending {
            token: "t".to_owned(),
        });
        assert_eq!(pending.code, spacedeck::contract::ErrorCode::Internal);
        assert_eq!(pending.data.as_ref().unwrap()["retryable"], true);

        let conflict = submit_error(schedule::SubmitError::TokenConflict {
            token: "t".to_owned(),
            owner: "o".to_owned(),
        });
        assert_eq!(
            conflict.code,
            spacedeck::contract::ErrorCode::InvalidArguments
        );
        assert_eq!(conflict.kind, crate::state::FaceErrorKind::Refused);
        let rpc = rmcp::ErrorData::from(conflict);
        assert_eq!(rpc.code, rmcp::model::ErrorCode::INVALID_PARAMS);
        assert!(rpc.data.unwrap().get("retryable").is_none());
    }

    /// A target that answered with a failed command is not worth a retry, and
    /// the projection says so, as the CLI does.
    #[test]
    fn a_remote_failure_is_not_retryable() {
        let error = coordinated_job_client_error(spacedeck::jobs::JobClientError::RemoteFailed {
            operation: "log read".to_owned(),
            host: "worker.example".to_owned(),
            exit: 1,
            stderr: "denied".to_owned(),
        });
        let data = error.data.expect("remote failure details");
        assert_eq!(data["host"], "worker.example");
        assert_eq!(data["retryable"], false);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod filtered_job_status_deadline_tests {
    use super::super::{JobStatusArgs, Spacedeck, answers};
    use spacedeck::transport::{BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Answers every host from this machine except `wedged`, whose exchanges
    /// never finish: a host that accepted the connection and then stalled.
    struct WedgedTransport {
        local: LocalTransport,
    }

    impl Transport for WedgedTransport {
        fn exec<'a>(
            &'a self,
            host: &'a spacedeck::Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            if host.name == "wedged" {
                Box::pin(std::future::pending())
            } else {
                self.local.exec(host, command, stdin)
            }
        }
    }

    /// The filtered paths' deadline. Long enough that the answering host's
    /// local poll finishes on a loaded machine, short against the guard.
    const DEADLINE: Duration = Duration::from_secs(5);
    /// How long a request may take before the test calls it held.
    const GUARD: Duration = Duration::from_secs(60);
    /// Scheduling allowance past the deadline on a loaded machine: a request
    /// that answers later than this waited on something the deadline did not
    /// bound.
    const SLACK: Duration = Duration::from_secs(5);

    fn deck(name: &str) -> (Spacedeck, PathBuf) {
        let base = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-job-status-deadline-{}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(base.join("near")).unwrap();
        std::fs::create_dir_all(base.join("wedged")).unwrap();
        let text = format!(
            "[defaults]\nmax_concurrent = 4\ntelemetry_timeout = \"{}s\"\n\n\
             [hosts.near]\naddr = \"near.example\"\nstate_root = {:?}\n\n\
             [hosts.wedged]\naddr = \"wedged.example\"\nstate_root = {:?}\n",
            DEADLINE.as_secs(),
            base.join("near").to_string_lossy(),
            base.join("wedged").to_string_lossy(),
        );
        let (config, inventory) = spacedeck::Inventory::from_toml(&text).unwrap();
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(WedgedTransport {
                local: LocalTransport::new(),
            }),
            spacedeck::plan::PlanStore::at(base.join("plans")),
            None,
            None,
            None,
        );
        (deck, base)
    }

    async fn status(deck: &Spacedeck, args: JobStatusArgs) -> answers::JobStatus {
        let started = Instant::now();
        let answer = tokio::time::timeout(GUARD, deck.job_status_operation(args))
            .await
            .expect("a wedged host held the filtered job-status request past its deadline")
            .expect("a filtered job status is an answer, not a refusal");
        assert!(
            started.elapsed() < DEADLINE + SLACK,
            "answered after {:?}, past the {DEADLINE:?} deadline",
            started.elapsed()
        );
        answer
    }

    #[tokio::test]
    async fn gang_status_names_a_wedged_host_within_the_deadline() {
        let (deck, base) = deck("gang");
        let answer = status(
            &deck,
            JobStatusArgs {
                job_id: None,
                manifest_id: None,
                gang_id: Some("trainers".to_owned()),
                hosts: None,
            },
        )
        .await;
        let answers::JobStatus::Gang(gang) = answer else {
            panic!("a gang id answers a gang status");
        };
        assert_eq!(gang.unreachable_hosts, vec!["wedged".to_owned()]);
        assert_eq!(gang.unreachable, 1);
        assert!(gang.ranks.is_empty());
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn manifest_status_names_a_wedged_host_within_the_deadline() {
        let (deck, base) = deck("manifest");
        let answer = status(
            &deck,
            JobStatusArgs {
                job_id: None,
                manifest_id: Some("sweep".to_owned()),
                gang_id: None,
                hosts: None,
            },
        )
        .await;
        let answers::JobStatus::Manifest(manifest) = answer else {
            panic!("a manifest id answers a manifest status");
        };
        assert_eq!(manifest.unreachable_hosts, vec!["wedged".to_owned()]);
        assert_eq!(manifest.unreachable, 1);
        assert!(manifest.jobs.is_empty());
        assert_eq!(manifest.unreadable, 0);
        let _ = std::fs::remove_dir_all(base);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod plans_list_tests {
    use super::super::{NoArgs, Spacedeck};
    use crate::state::{GRANT, Grant};
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::LocalTransport;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    #[tokio::test]
    async fn lists_every_pending_token_and_redacts_them_for_read_only_grant() {
        const PLAN_COUNT: usize = 40;
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-plans-list-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();

        let (config, inventory) =
            spacedeck::Inventory::from_toml("[defaults]\nmax_concurrent = 4\n").unwrap();
        let store = PlanStore::at(base.join("plans"));
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(LocalTransport::new()),
            store.clone(),
            None,
            None,
            None,
        );

        let now = spacedeck::plan::now_secs();
        let mut minted = BTreeSet::new();
        for index in 0..PLAN_COUNT {
            let plan = store
                .mint(
                    "run",
                    &format!("pending plan {index}"),
                    &[],
                    serde_json::json!({"index": index}),
                    3600,
                    now,
                )
                .unwrap();
            assert!(minted.insert(plan.token));
        }

        let full = deck.plans_list_operation(NoArgs {}).await.unwrap();
        let listed: BTreeSet<_> = full.plans.into_iter().map(|plan| plan.token).collect();
        assert_eq!(listed, minted, "plans_list must return every pending token");

        let read_only = GRANT
            .scope(Grant::ReadOnly, deck.plans_list_operation(NoArgs {}))
            .await
            .unwrap();
        assert_eq!(read_only.plans.len(), PLAN_COUNT);
        assert!(
            read_only
                .plans
                .iter()
                .all(|plan| { plan.token == "(redacted: this token needs the full grant)" })
        );

        let _ = std::fs::remove_dir_all(base);
    }
}
