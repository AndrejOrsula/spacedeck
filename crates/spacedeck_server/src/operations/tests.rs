#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod coordinated_run_tests {
    use super::super::{DrainWarnings, Spacedeck};
    use crate::state;
    use crate::state::FaceErrorKind;
    #[cfg(feature = "mcp")]
    use rmcp::model;
    #[cfg(feature = "mcp")]
    use serde_json::json;
    use spacedeck::gang::{GangPlan, OnWorkerExit, Placement};
    use spacedeck::job::{JobId, JobStatus};
    use spacedeck::jobs::{GangRankAcknowledgement, JobClientError, SubmitOrigin};
    use spacedeck::run::RunId;
    use spacedeck::schedule::DrainObserver as _;
    use spacedeck::{contract, schedule, transport};
    use std::{sync, thread};

    #[test]
    fn drain_warnings_ride_on_the_answer_note_once() {
        let warnings = DrainWarnings::default();
        let warn = |message: &str| warnings.report(message);
        let lost = schedule::JobOutcome {
            index: 0,
            id: JobId::mint(),
            host: "edge".to_owned(),
            tag: None,
            status: JobStatus::Lost,
            slots: 1,
            placed_at_unix_ms: 0,
        };
        schedule::Recorder::for_manifest("reclaim")
            .reporting_to(&warn)
            .reclaim_failed(
                &lost,
                &JobClientError::Transport(transport::TransportError::ExecFailed {
                    host: "edge".to_owned(),
                    message: "injected reclaim failure".to_owned(),
                }),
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
        let warnings = sync::Arc::new(DrainWarnings::default());
        let poisoned = sync::Arc::clone(&warnings);
        let joined = thread::spawn(move || {
            let mut kept = poisoned.0.lock().unwrap();
            kept.warnings.push("must not leak".to_owned());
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

    fn acknowledged_progress_error() -> JobClientError {
        JobClientError::AcknowledgedRunProgress {
            run_id: RunId::parse("e".repeat(64)).unwrap(),
            member_id: "member-0".to_owned(),
            job_id: "sd-job-acknowledged".to_owned(),
            host: "worker.example".to_owned(),
            source: Box::new(JobClientError::Transport(
                transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "run progress write failed".to_owned(),
                },
            )),
        }
    }

    fn partial_gang_launch_error() -> JobClientError {
        JobClientError::PartialGangLaunch {
            submission_id: "submission-1".to_owned(),
            acknowledged: vec![GangRankAcknowledgement {
                rank: 0,
                host: "worker.example".to_owned(),
                job_id: JobId::parse("sd-01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
                origin: SubmitOrigin::Created,
            }],
            source: Box::new(JobClientError::Transport(
                transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "gang progress write failed".to_owned(),
                },
            )),
        }
    }

    #[test]
    fn ambiguous_run_error_lists_selectable_ids() {
        let first = RunId::parse("a".repeat(64)).unwrap();
        let second = RunId::parse("b".repeat(64)).unwrap();
        let error =
            super::super::coordinated_selection_error(&schedule::ResumeError::AmbiguousRuns {
                name: "sweep".to_owned(),
                run_ids: vec![first, second],
            });
        assert_eq!(error.code, contract::ErrorCode::InvalidArguments);
        let data = error.data.expect("structured run-selection details");
        assert_eq!(data["run_error"]["schema"], "spacedeck/run-error-v1");
        assert_eq!(data["run_error"]["kind"], "ambiguous_run");
        assert_eq!(data["run_error"]["candidate_run_ids"][0], "a".repeat(64));
        assert_eq!(data["run_error"]["candidate_run_ids"][1], "b".repeat(64));
    }

    #[test]
    fn explicit_unknown_run_stays_not_found_and_invalid_selector_is_typed() {
        let run_id = RunId::parse("c".repeat(64)).unwrap();
        let error = super::super::coordinated_selection_error(&schedule::ResumeError::UnknownRun {
            name: "sweep".to_owned(),
            run_id,
        });
        assert_eq!(error.code, contract::ErrorCode::NotFound);
        assert_eq!(
            error.data.expect("structured unknown run details")["run_error"]["kind"],
            "unknown_run"
        );

        let invalid = super::super::parse_run_selector(Some("short")).unwrap_err();
        assert_eq!(invalid.code, contract::ErrorCode::InvalidArguments);
        assert_eq!(
            invalid.data.expect("structured invalid selector details")["run_error"]["kind"],
            "invalid_run_id"
        );
    }

    #[test]
    fn gang_resume_rejects_empty_retained_membership() {
        let plan = GangPlan {
            name: "empty-gang".to_owned(),
            workers: 1,
            min_workers: 1,
            max_parallel: None,
            placement: Placement::Spread,
            coord_port: 5555,
            worker_port_base: None,
            on_worker_exit: OnWorkerExit::Kill,
            ranks: Vec::new(),
            on: "all".to_owned(),
        };
        let Err(error) = Spacedeck::validate_gang_resume("empty-gang", &plan, &[], &[]) else {
            panic!("empty membership cannot be resumed");
        };
        assert_eq!(error.code, contract::ErrorCode::NotFound);
        assert!(error.message.contains("no retained ranks to resume"));
    }

    #[test]
    fn immutable_run_cap_refusal_is_versioned_and_typed() {
        let run_id = RunId::parse("d".repeat(64)).unwrap();
        let error = super::super::resume_error(&schedule::ResumeError::RunCapIncrease {
            run_id,
            persisted: 2,
            requested: 4,
        });
        assert_eq!(error.code, contract::ErrorCode::InvalidArguments);
        let data = error.data.expect("structured run-cap details");
        assert_eq!(data["run_error"]["schema"], "spacedeck/run-error-v1");
        assert_eq!(data["run_error"]["kind"], "cap_increase_refused");
        assert_eq!(data["run_error"]["persisted_max_parallel"], 2);
        assert_eq!(data["run_error"]["requested_max_parallel"], 4);
    }

    #[test]
    fn coordinated_resume_transport_error_retains_source_host_and_retryability() {
        let error =
            super::super::coordinated_resume_error(schedule::CoordinatedResumeError::Client(
                JobClientError::Transport(transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "run catalog is unavailable".to_owned(),
                }),
            ));

        assert_eq!(error.code, contract::ErrorCode::Unreachable);
        let data = error.data.expect("host and retryability details");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], true);
    }

    #[test]
    fn coordinated_resume_acknowledgment_keeps_failure_and_target_context_separate() {
        let error = super::super::coordinated_resume_error(
            schedule::CoordinatedResumeError::Client(acknowledged_progress_error()),
        );

        assert_eq!(error.code, contract::ErrorCode::Unreachable);
        assert!(error.message.contains("target worker.example acknowledged"));
        assert!(error.message.contains("run progress write failed"));
        assert!(error.message.contains("reconcile before retrying"));
        let data = error.data.expect("failure host and non-retryable outcome");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], false);
    }

    #[test]
    fn strict_submit_acknowledgment_retains_failure_and_target_context() {
        let error = super::super::submit_error(schedule::SubmitError::Client(
            acknowledged_progress_error(),
        ));

        assert_eq!(error.code, contract::ErrorCode::Unreachable);
        assert!(error.message.contains("target worker.example acknowledged"));
        assert!(error.message.contains("run progress write failed"));
        assert!(error.message.contains("reconcile before retrying"));
        let data = error.data.expect("failure host and non-retryable outcome");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], false);
    }

    #[test]
    fn partial_gang_launch_keeps_source_classification_and_refuses_automatic_retry() {
        let error =
            super::super::submit_error(schedule::SubmitError::Client(partial_gang_launch_error()));

        assert_eq!(error.code, contract::ErrorCode::Unreachable);
        assert!(error.message.contains("rank 0 on worker.example"));
        assert!(error.message.contains("gang progress write failed"));
        let data = error
            .data
            .as_ref()
            .expect("failure host and non-retryable outcome");
        assert_eq!(data["host"], "authority.example");
        assert_eq!(data["retryable"], false);

        #[cfg(feature = "mcp")]
        {
            let rpc = rmcp::ErrorData::from(error);
            assert_eq!(rpc.code, model::ErrorCode::INTERNAL_ERROR);
            let rpc_data = rpc.data.expect("typed failure details in the RPC envelope");
            assert_eq!(rpc_data["code"], json!(contract::ErrorCode::Unreachable));
            assert_eq!(rpc_data["host"], "authority.example");
            assert_eq!(rpc_data["retryable"], false);
            assert!(rpc.message.contains("rank 0 on worker.example"));
        }
    }

    #[cfg(feature = "mcp")]
    #[test]
    fn strict_submit_job_failures_are_rpc_internal_errors_with_details() {
        let direct =
            rmcp::ErrorData::from(super::super::submit_error(schedule::SubmitError::Client(
                JobClientError::Transport(transport::TransportError::Unreachable {
                    host: "authority.example".to_owned(),
                    message: "run catalog is unavailable".to_owned(),
                }),
            )));
        assert_eq!(direct.code, model::ErrorCode::INTERNAL_ERROR);
        let direct_data = direct.data.expect("transport failure details");
        assert_eq!(direct_data["code"], json!(contract::ErrorCode::Unreachable));
        assert_eq!(direct_data["host"], "authority.example");
        assert_eq!(direct_data["retryable"], true);

        let acknowledged = rmcp::ErrorData::from(super::super::submit_error(
            schedule::SubmitError::Client(acknowledged_progress_error()),
        ));
        assert_eq!(acknowledged.code, model::ErrorCode::INTERNAL_ERROR);
        let acknowledged_data = acknowledged.data.expect("acknowledged progress details");
        assert_eq!(
            acknowledged_data["code"],
            json!(contract::ErrorCode::Unreachable)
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
        let pending = super::super::submit_error(schedule::SubmitError::TokenPending {
            token: "t".to_owned(),
        });
        assert_eq!(pending.code, contract::ErrorCode::Internal);
        assert_eq!(pending.data.as_ref().unwrap()["retryable"], true);

        let conflict = super::super::submit_error(schedule::SubmitError::TokenConflict {
            token: "t".to_owned(),
            owner: "o".to_owned(),
        });
        assert_eq!(conflict.code, contract::ErrorCode::InvalidArguments);
        assert_eq!(conflict.kind, FaceErrorKind::Refused);
        #[cfg(feature = "mcp")]
        {
            let rpc = rmcp::ErrorData::from(conflict);
            assert_eq!(rpc.code, model::ErrorCode::INVALID_PARAMS);
            assert!(rpc.data.unwrap().get("retryable").is_none());
        }
    }

    /// A submit refused over its run selection says which rule refused it,
    /// as versioned run-error data an agent can branch on.
    #[test]
    fn run_selection_submit_refusals_are_typed() {
        let kind_of = |error: schedule::SubmitError| {
            let error = super::super::submit_error(error);
            assert_eq!(error.kind, FaceErrorKind::Refused);
            let data = error.data.expect("structured run-selection details");
            assert_eq!(data["run_error"]["schema"], "spacedeck/run-error-v1");
            (error.code, data["run_error"]["kind"].clone())
        };
        assert_eq!(
            kind_of(schedule::SubmitError::RunCoordinationRequired),
            (
                contract::ErrorCode::InvalidArguments,
                "coordination_required".into()
            )
        );
        assert_eq!(
            kind_of(schedule::SubmitError::RunIdNotSelectable),
            (
                contract::ErrorCode::InvalidArguments,
                "run_id_not_selectable".into()
            )
        );
        let run_id = RunId::parse("c".repeat(64)).unwrap();
        assert_eq!(
            kind_of(schedule::SubmitError::RunSelection(Box::new(
                schedule::ResumeError::UnknownRun {
                    name: "sweep".to_owned(),
                    run_id,
                }
            ))),
            (contract::ErrorCode::NotFound, "unknown_run".into())
        );
    }

    /// A coordinated resume refused by the run's own record carries the run
    /// and the values that disagree, not only a sentence.
    #[test]
    fn coordinated_resume_record_refusals_carry_the_run_and_the_disagreement() {
        let run_id = RunId::parse("d".repeat(64)).unwrap();
        let identity =
            super::super::coordinated_resume_error(schedule::CoordinatedResumeError::Identity {
                manifest_id: "sweep".to_owned(),
                run_id: run_id.clone(),
                detail: "manifest digest differs".to_owned(),
            });
        assert_eq!(identity.kind, FaceErrorKind::Refused);
        assert_eq!(
            identity.message,
            format!(
                "coordinated run {} for manifest \"sweep\" cannot resume: manifest digest differs",
                run_id.as_str()
            )
        );
        let data = identity.data.expect("identity details");
        assert_eq!(data["code"], "invalid_arguments");
        assert_eq!(data["run_error"]["kind"], "identity_mismatch");
        assert_eq!(data["run_error"]["manifest_id"], "sweep");
        assert_eq!(data["run_error"]["run_id"], run_id.as_str());
        assert_eq!(data["run_error"]["detail"], "manifest digest differs");

        let cap =
            super::super::coordinated_resume_error(schedule::CoordinatedResumeError::CapIncrease {
                run_id: run_id.clone(),
                persisted: 2,
                requested: 4,
            });
        assert_eq!(
            cap.message,
            format!(
                "coordinated run {} has immutable max_parallel 2; requested 4",
                run_id.as_str()
            )
        );
        let data = cap.data.expect("cap details");
        assert_eq!(data["run_error"]["kind"], "cap_increase_refused");
        assert_eq!(data["run_error"]["run_id"], run_id.as_str());
        assert_eq!(data["run_error"]["persisted_max_parallel"], 2);
        assert_eq!(data["run_error"]["requested_max_parallel"], 4);
    }

    /// A target that answered with a failed command is not worth a retry, and
    /// the projection says so, as the CLI does.
    #[test]
    fn a_remote_failure_is_not_retryable() {
        let error = state::coordinated_job_client_error(JobClientError::RemoteFailed {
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
mod wake_went_out_tests {
    use super::super::wake_went_out;
    use spacedeck::contract::{HostResult, Summary};

    #[test]
    fn wake_success_requires_the_selected_delivery_route_to_succeed() {
        let local_success = vec![("broadcast".to_owned(), None)];
        let local_failure = vec![("broadcast".to_owned(), Some("send failed".to_owned()))];
        assert!(wake_went_out(
            false,
            &local_success,
            &[],
            &Summary::default()
        ));
        assert!(!wake_went_out(
            false,
            &local_failure,
            &[],
            &Summary::default()
        ));

        let relays = vec![HostResult::ok("relay-a", 0, String::new(), 0)];
        assert!(wake_went_out(true, &[], &[], &Summary::default()));
        assert!(!wake_went_out(
            true,
            &[],
            &relays,
            &Summary {
                total: 2,
                failed: 2,
                ..Summary::default()
            }
        ));
        assert!(wake_went_out(
            true,
            &[],
            &relays,
            &Summary {
                total: 2,
                ok: 2,
                ..Summary::default()
            }
        ));
    }
}

#[cfg(test)]
mod history_filter_tests {
    use super::super::HistoryFilter;
    use spacedeck::audit::{AuditEntry, Face};

    fn entry(id: &str, actor: &str, action: &str, host: &str, plan_only: bool) -> AuditEntry {
        let mut entry = AuditEntry::new(Face::Cli, action).hosts([host]);
        entry.id = id.to_owned();
        entry.actor = actor.to_owned();
        if plan_only {
            entry = entry.plan_only();
        }
        entry
    }

    /// Every history filter dimension selects only the records requested.
    #[test]
    fn admits_filters_plans_actor_action_and_host_as_a_group() {
        let records = [
            entry("ordinary", "alice", "submit", "h1", false),
            entry("planned", "alice", "submit", "h1", true),
            entry("other-actor", "bob", "submit", "h1", false),
            entry("other-action", "alice", "cancel", "h1", false),
            entry("other-host", "alice", "submit", "h2", false),
        ];
        let cases = [
            (
                "defaults omit plans",
                false,
                "",
                None,
                None,
                vec!["ordinary", "other-actor", "other-action", "other-host"],
            ),
            (
                "plans includes plans",
                true,
                "",
                None,
                None,
                vec![
                    "ordinary",
                    "planned",
                    "other-actor",
                    "other-action",
                    "other-host",
                ],
            ),
            (
                "actor exact match",
                true,
                "alice",
                None,
                None,
                vec!["ordinary", "planned", "other-action", "other-host"],
            ),
            (
                "empty actor means all actors",
                true,
                "",
                None,
                None,
                vec![
                    "ordinary",
                    "planned",
                    "other-actor",
                    "other-action",
                    "other-host",
                ],
            ),
            (
                "action exact match",
                true,
                "",
                Some("submit"),
                None,
                vec!["ordinary", "planned", "other-actor", "other-host"],
            ),
            (
                "host membership",
                true,
                "",
                None,
                Some("h1"),
                vec!["ordinary", "planned", "other-actor", "other-action"],
            ),
        ];

        for (name, plans, actor, action, host, expected) in cases {
            let filter = HistoryFilter {
                plans,
                actor: actor.to_owned(),
                action: action.map(str::to_owned),
                host: host.map(str::to_owned),
            };
            let admitted: Vec<_> = records
                .iter()
                .filter(|record| filter.admits(record))
                .map(|record| record.id.as_str())
                .collect();
            assert_eq!(admitted, expected, "case: {name}");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod filtered_job_status_deadline_tests {
    use super::super::{JobStatusArgs, Spacedeck, answers};
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::{BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use std::{fs, future, process};
    use tokio::time;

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
                Box::pin(future::pending())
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
            process::id()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(base.join("near")).unwrap();
        fs::create_dir_all(base.join("wedged")).unwrap();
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
            PlanStore::at(base.join("plans")),
            None,
            None,
            None,
        );
        (deck, base)
    }

    async fn status(deck: &Spacedeck, args: JobStatusArgs) -> answers::JobStatus {
        let started = Instant::now();
        let answer = time::timeout(GUARD, deck.job_status_operation(args))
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
        let _ = fs::remove_dir_all(base);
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
        let _ = fs::remove_dir_all(base);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod plans_list_tests {
    use super::super::{NoArgs, Spacedeck};
    use crate::state::{GRANT, Grant};
    use spacedeck::plan;
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::LocalTransport;
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::{fs, process};

    #[tokio::test]
    async fn lists_every_pending_token_and_redacts_them_for_read_only_grant() {
        const PLAN_COUNT: usize = 40;
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-plans-list-{}", process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();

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

        let now = plan::now_secs();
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

        let _ = fs::remove_dir_all(base);
    }
}
