//! Tests for `resume`.

use super::gang;
use super::gang::GangRanks;
use crate::error::CliError;
use crate::job_cmds::test_support;
use crate::job_cmds::test_support::FOLLOW_JOB_ID;
use clap::Parser as _;
use spacedeck::contract::{ErrorCode, ExitCode};
#[cfg(unix)]
use spacedeck::gang::GangPlan;
use spacedeck::job::{JobId, JobStatus};
#[cfg(unix)]
use spacedeck::jobs::SubmitRequest;
use spacedeck::jobs::{
    JobClient, JobClientError, ManifestJob, ManifestJobKey, ManifestJobs, UnreachableManifestHost,
    UnreadableJob,
};
use spacedeck::manifest::Manifest;
#[cfg(unix)]
use spacedeck::manifest::RenderedCommand;
use spacedeck::schedule::Resumption;
#[cfg(unix)]
use spacedeck::transport::LocalTransport;
use spacedeck::transport::TransportError;
use spacedeck::{Host, contract};
use std::collections::BTreeMap;
#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::iter;
#[cfg(unix)]
use std::process;

#[test]
fn resume_run_id_is_optional_and_requires_canonical_lowercase_hex() {
    let omitted = crate::Cli::try_parse_from(["spacedeck", "resume", "sweep"])
        .expect("resume without a selector remains valid");
    let Some(crate::Command::Resume(args)) = omitted.command else {
        panic!("expected resume command");
    };
    assert_eq!(args.coordinated_run_id().unwrap(), None);

    let selected =
        crate::Cli::try_parse_from(["spacedeck", "resume", "sweep", "--run-id", &"a".repeat(64)])
            .expect("canonical selector parses");
    let Some(crate::Command::Resume(args)) = selected.command else {
        panic!("expected resume command");
    };
    assert_eq!(
        args.coordinated_run_id().unwrap().unwrap().as_str(),
        "a".repeat(64)
    );

    let malformed =
        crate::Cli::try_parse_from(["spacedeck", "resume", "sweep", "--run-id", &"A".repeat(64)])
            .expect("clap preserves selector for typed validation");
    let Some(crate::Command::Resume(args)) = malformed.command else {
        panic!("expected resume command");
    };
    let error = args
        .coordinated_run_id()
        .expect_err("uppercase is noncanonical");
    assert_eq!(error.code, Some(contract::ErrorCode::InvalidArguments));
}

/// `resume` without `--on` is no narrowing, so core places inside
/// the stored manifest's own `on`. The flag used to default to `@all` and
/// was passed on as a narrowing that replaced that `on`, so a plain
/// resume of an `on = "@queues"` sweep placed on every exec host. Only the
/// manifest search still defaults to `@all`.
#[test]
fn resume_without_on_is_no_narrowing_and_searches_everywhere() {
    let cli =
        crate::Cli::try_parse_from(["spacedeck", "--json", "resume", "sweep", "--plan"]).unwrap();
    let Some(crate::Command::Resume(args)) = cli.command else {
        panic!("expected resume command");
    };
    assert_eq!(args.on, None);
    assert_eq!(args.search_expression(), "@all");

    let cli =
        crate::Cli::try_parse_from(["spacedeck", "resume", "sweep", "--on", "queue1"]).unwrap();
    let Some(crate::Command::Resume(args)) = cli.command else {
        panic!("expected resume command");
    };
    assert_eq!(args.on.as_deref(), Some("queue1"));
    assert_eq!(args.search_expression(), "queue1");
}

#[test]
fn a_gang_resume_that_could_not_read_a_host_refuses_without_advising_a_new_token() {
    // A rank may still run on the host that did not answer, so
    // "submit it again with a new --token" would be a duplicate launch.
    let unreachable = |host: &str| UnreachableManifestHost {
        host: host.to_owned(),
        error: JobClientError::Transport(TransportError::Unreachable {
            host: host.to_owned(),
            message: "connection refused".to_owned(),
        }),
    };
    let read = ManifestJobs {
        unreachable: vec![unreachable("queue2"), unreachable("queue1")],
        ..ManifestJobs::default()
    };
    let error =
        gang::retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
    assert_eq!(error.exit, ExitCode::TotalFailure);
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.host, None, "two hosts, so no one host");
    assert_eq!(error.retryable, Some(true));
    assert!(
        error.message.contains("queue1") && error.message.contains("queue2"),
        "{error}"
    );
    assert!(!error.message.contains("--token"), "{error}");

    let read = ManifestJobs {
        unreachable: vec![unreachable("queue1")],
        ..ManifestJobs::default()
    };
    let error =
        gang::retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
    assert_eq!(error.host.as_deref(), Some("queue1"));

    // Every host answered and none holds a rank: the caller's error, and
    // only now is a fresh submission the advice.
    let error = gang::retained_gang_ranks("llm", "@queues", ManifestJobs::default(), None)
        .expect_err("no ranks");
    assert_eq!(error.exit, ExitCode::Usage);
    assert_eq!(error.code, Some(ErrorCode::NotFound));
    assert!(error.message.contains("--token"), "{error}");
}

/// A gang stored with `on = "a,b"`, its only retained rank on `b`, and
/// resumed with `--on a`. the ranks are read on every host of the
/// stored `on`, not only on `--on`, so the rank on `b` is found (never
/// "submit it again with a new --token") and `b` is handed to supervision;
/// an unanswered `b` refuses without `--on` and is named when `--on a`
/// leaves it out; a stored `on` that no longer resolves is refused rather
/// than read on less.
#[cfg(unix)]
#[allow(
    clippy::too_many_lines,
    reason = "one fixture walks the read, the refusal, the exclusion and the host-set error"
)]
#[tokio::test]
async fn a_gang_resume_narrowed_with_on_still_reads_every_host_of_the_stored_on() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-cli-gang-resume-read-{}", process::id()));
    let _ = fs::remove_dir_all(&root);
    let mut a = test_support::test_host("a");
    a.state_root = Some(root.join("a").to_string_lossy().into_owned());
    let mut b = test_support::test_host("b");
    b.state_root = Some(root.join("b").to_string_lossy().into_owned());
    let pool = [a.clone(), b.clone()];
    let resolve = move |expression: &str| -> Result<Vec<Host>, CliError> {
        expression
            .split(',')
            .map(|name| {
                pool.iter()
                    .find(|host| host.name == name.trim())
                    .cloned()
                    .ok_or_else(|| {
                        CliError::classified(
                            format!("unknown host {name:?}"),
                            ErrorCode::InvalidHostSet,
                        )
                    })
            })
            .collect()
    };
    let text = "[manifest]\nname = \"g\"\nkind = \"gang\"\non = \"a,b\"\nworkers = 1\n\
                coord_port = 29512\n\n[job]\ncommand = [\"true\"]\n";
    let manifest = Manifest::from_toml(text).expect("gang manifest");
    let plan = GangPlan::from_manifest(&manifest).expect("gang plan");

    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let rank = client
        .submit(
            &b,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                manifest_id: Some("g".to_owned()),
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .expect("rank placed on b");

    let search = vec![a.clone()];
    let read = gang::read_gang_ranks(
        &client,
        "g",
        &manifest,
        &plan,
        &search,
        Some("a"),
        &resolve,
        2,
        None,
    )
    .await
    .expect("the rank on b is read");
    assert_eq!(read.ranks.len(), 1);
    assert_eq!(read.ranks[0].host, "b");
    assert_eq!(read.ranks[0].meta.job_id, rank);
    assert!(read.unread_excluded.is_empty());
    let watched: Vec<_> = read.read_hosts.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(watched, vec!["a", "b"], "supervision sees every rank host");

    // `b` down: refused without a narrowing and inside one, never "no ranks".
    let down = LocalTransport::new().with_unreachable("b");
    let down_client = JobClient::new(&down);
    for narrowing in [None, Some("a,b")] {
        let Err(error) = gang::read_gang_ranks(
            &down_client,
            "g",
            &manifest,
            &plan,
            &search,
            narrowing,
            &resolve,
            2,
            None,
        )
        .await
        else {
            panic!("{narrowing:?}: an unanswered b refuses");
        };
        assert_eq!(error.code, Some(ErrorCode::Unreachable), "{narrowing:?}");
        assert_eq!(error.host.as_deref(), Some("b"));
        assert!(!error.message.contains("--token"), "{error}");
    }
    // `--on a` leaves `b` out: named, and with no rank read it is still
    // not the fresh-submission advice.
    let Err(error) = gang::read_gang_ranks(
        &down_client,
        "g",
        &manifest,
        &plan,
        &search,
        Some("a"),
        &resolve,
        2,
        None,
    )
    .await
    else {
        panic!("no rank on the hosts that answered");
    };
    assert_eq!(error.code, Some(ErrorCode::NotFound));
    assert!(
        error.message.contains('b') && !error.message.contains("--token"),
        "{error}"
    );
    let GangRanks {
        ranks,
        unread_excluded: excluded,
    } = gang::retained_gang_ranks(
        "g",
        "a",
        ManifestJobs {
            jobs: read
                .ranks
                .iter()
                .map(|row| ManifestJob {
                    host: row.host.clone(),
                    meta: row.meta.clone(),
                    status: row.status.clone(),
                })
                .collect(),
            unreachable: vec![UnreachableManifestHost {
                host: "b".to_owned(),
                error: JobClientError::Transport(TransportError::Unreachable {
                    host: "b".to_owned(),
                    message: "connection refused".to_owned(),
                }),
            }],
            ..ManifestJobs::default()
        },
        Some(&iter::once("a".to_owned()).collect()),
    )
    .expect("b left out by --on");
    assert_eq!(ranks.len(), 1);
    assert_eq!(excluded, vec!["b".to_owned()]);

    // The stored `on` no longer resolves: refused, not read on less.
    let gone =
        Manifest::from_toml(&text.replace("on = \"a,b\"", "on = \"a,c\"")).expect("gang manifest");
    let Err(error) = gang::read_gang_ranks(
        &client,
        "g",
        &gone,
        &plan,
        &search,
        Some("a"),
        &resolve,
        2,
        None,
    )
    .await
    else {
        panic!("an unresolvable stored on refuses");
    };
    assert_eq!(error.code, Some(ErrorCode::InvalidHostSet));

    let _ = fs::remove_dir_all(root);
}

/// The resume `--json` head names the hosts `--on` left out unread, so an
/// agent reading only stdout learns its points were not counted.
#[test]
fn a_resume_json_head_carries_unread_excluded() {
    let manifest = Manifest::from_toml(
        "[manifest]\nname = \"sweep\"\non = \"a,b\"\n\n[matrix]\nseed = [0, 1]\n\n\
         [job]\ncommand = [\"true\"]\n",
    )
    .expect("matrix manifest");
    let planned = manifest.expand(16).expect("expands");
    let diagnostic_id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
    let liveness_errors = BTreeMap::from([(
        ("a".to_owned(), diagnostic_id.clone()),
        "process_group_liveness_unknown".to_owned(),
    )]);
    let found = Resumption {
        found_on: "a".to_owned(),
        max_parallel: 1,
        remaining: planned.clone(),
        planned,
        manifest,
        existing: Vec::new(),
        liveness_errors,
        hosts: vec![test_support::test_host("a")],
        observation_hosts: vec![test_support::test_host("a"), test_support::test_host("b")],
        host_sets: BTreeMap::new(),
        unread_excluded: vec!["b".to_owned()],
    };
    let cli = crate::Cli::try_parse_from(["spacedeck", "resume", "sweep", "--on", "a"])
        .expect("resume args");
    let Some(crate::Command::Resume(args)) = cli.command else {
        panic!("expected resume command");
    };
    let run_id = "a".repeat(64);
    let head = super::resume_head_json(&args, &found, true, Some(&run_id)).expect("resume preview");
    assert_eq!(head["unread_excluded"], serde_json::json!(["b"]));
    assert_eq!(head["run_id"], run_id);
    assert_eq!(head["candidates"], serde_json::json!(["a"]));
    assert_eq!(head["type"], "manifest");
    assert_eq!(head["remaining"], 2);
    assert_eq!(head["jobs"].as_array().map(Vec::len), Some(2));
    assert_eq!(head["jobs"][0]["command"], serde_json::json!(["true"]));
    assert!(head["jobs"][0].get("env").is_none());
    assert_eq!(
        head["liveness_errors"],
        serde_json::json!([{
            "host": "a",
            "job_id": diagnostic_id,
            "liveness_error": "process_group_liveness_unknown",
        }])
    );

    let found = Resumption {
        unread_excluded: Vec::new(),
        ..found
    };
    let head = super::resume_head_json(&args, &found, false, None).expect("resume preview");
    assert_eq!(head["unread_excluded"], serde_json::json!([]));
    assert!(head.get("type").is_none());
}

/// One host that will not come back by itself makes the whole refusal not
/// retryable: the first host's answer is not everyone's.
#[test]
fn a_gang_resume_is_retryable_only_when_every_unread_host_is() {
    let refused = JobClientError::Transport(TransportError::AuthFailed {
        host: "queue2".to_owned(),
        message: "permission denied".to_owned(),
    });
    let down = JobClientError::Transport(TransportError::Unreachable {
        host: "queue1".to_owned(),
        message: "connection refused".to_owned(),
    });
    let read = ManifestJobs {
        unreachable: vec![
            UnreachableManifestHost {
                host: "queue2".to_owned(),
                error: refused,
            },
            UnreachableManifestHost {
                host: "queue1".to_owned(),
                error: down,
            },
        ],
        ..ManifestJobs::default()
    };
    let error =
        gang::retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.retryable, Some(false), "{error}");
}

/// A resume refusal whose hosts failed for reasons the transport did not
/// classify still says `retryable`, as `false`: the rule `cancel` follows,
/// so a caller reads one field the same way on both verbs.
#[test]
fn a_resume_refusal_of_unknown_retryability_is_not_retryable() {
    let read = ManifestJobs {
        unreachable: vec![UnreachableManifestHost {
            host: "queue1".to_owned(),
            error: JobClientError::NoSuchJob {
                id: FOLLOW_JOB_ID.to_owned(),
                host: "queue1".to_owned(),
                message: "no such job".to_owned(),
            },
        }],
        ..ManifestJobs::default()
    };
    let error =
        gang::retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.retryable, Some(false), "{error}");
}

/// A rank host that answered with a record nobody can read refuses the
/// resume, but as an unreadable record naming the directory — not as a
/// host that is down, and not retryable.
#[test]
fn a_gang_resume_over_an_unreadable_record_names_the_directory() {
    let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
    let read = ManifestJobs {
        unreadable: vec![UnreadableJob {
            host: "queue1".to_owned(),
            job_id: id.clone(),
            path: format!("/home/me/.local/state/spacedeck/m/jobs/{id}"),
            error: JobClientError::CorruptMetadata {
                id: id.to_string(),
                host: "queue1".to_owned(),
                message: "expected value".to_owned(),
            },
        }],
        ..ManifestJobs::default()
    };
    let error =
        gang::retained_gang_ranks("llm", "@queues", read, None).expect_err("unreadable record");
    assert_eq!(error.exit, ExitCode::TotalFailure);
    assert_eq!(error.code, Some(ErrorCode::Internal));
    assert_eq!(error.retryable, Some(false));
    assert_eq!(error.host.as_deref(), Some("queue1"));
    assert!(
        error.message.contains(&format!(
            "meta.json in /home/me/.local/state/spacedeck/m/jobs/{id}"
        )),
        "{error}"
    );
    assert!(!error.message.contains("--token"), "{error}");
}

#[test]
fn a_gang_resume_carries_the_manifest_liveness_sidecar_to_its_rows() {
    let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
    let meta = spacedeck::JobMeta {
        schema: "spacedeck.job/1".to_owned(),
        run_id: None,
        job_id: id.clone(),
        manifest_id: Some("llm".to_owned()),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
        gang_id: Some("llm".to_owned()),
        rank: Some(0),
        tag: None,
        host: "queue1".to_owned(),
        owner: "alice".to_owned(),
        submitted_at: "2026-09-20T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1 << 20,
        axes: BTreeMap::new(),
    };
    let mut liveness_errors = BTreeMap::new();
    liveness_errors.insert(
        ManifestJobKey {
            host: "queue1".to_owned(),
            job_id: id.clone(),
        },
        "supervisor_liveness_unknown".to_owned(),
    );
    let read = ManifestJobs {
        jobs: vec![ManifestJob {
            host: "queue1".to_owned(),
            meta,
            status: JobStatus::Running,
        }],
        liveness_errors,
        ..ManifestJobs::default()
    };

    let GangRanks {
        ranks: rows,
        unread_excluded: excluded,
    } = gang::retained_gang_ranks("llm", "@all", read, None).expect("complete retained read");
    assert!(excluded.is_empty());
    assert_eq!(rows[0].host, "queue1");
    assert_eq!(rows[0].meta.job_id, id);
    assert_eq!(rows[0].status, JobStatus::Running);
    assert_eq!(
        rows[0].liveness_error.as_deref(),
        Some("supervisor_liveness_unknown")
    );
}

#[test]
fn a_resume_whose_manifest_search_went_unanswered_is_a_fleet_failure() {
    let unreachable = |host: &str| UnreachableManifestHost {
        host: host.to_owned(),
        error: JobClientError::Transport(TransportError::Unreachable {
            host: host.to_owned(),
            message: "connection refused".to_owned(),
        }),
    };
    let one = gang::unanswered_resume("sweep", "@queues", vec![unreachable("queue3")]);
    assert_eq!(one.exit, ExitCode::TotalFailure);
    assert_eq!(one.code, Some(ErrorCode::Unreachable));
    assert_eq!(one.host.as_deref(), Some("queue3"), "{}", one.message);

    // No caller builds this for an empty list; it still refuses.
    let none = gang::unanswered_resume("sweep", "@queues", Vec::new());
    assert_eq!(none.exit, ExitCode::TotalFailure);
    assert_eq!(none.code, Some(ErrorCode::Unreachable));
    assert_eq!(
        none.message,
        "cannot resume manifest \"sweep\": the hosts matching @queues could not be read"
    );
}

/// A coordinated run's snapshot answers only as the gang its selector named.
#[test]
fn a_gang_snapshot_is_refused_unless_it_is_the_named_gang() {
    let gang = "[manifest]\nname = \"trainer\"\nkind = \"gang\"\nworkers = 1\nmin_workers = 1\n\
                on = \"local\"\non_worker_exit = \"ignore\"\n\n[job]\ncommand = [\"true\"]\n";
    let manifest = super::implementation::gang_snapshot(gang.as_bytes(), "trainer")
        .expect("the named gang's snapshot");
    assert_eq!(manifest.manifest.name, "trainer");

    let matrix = "[manifest]\nname = \"trainer\"\non = \"local\"\n\n[job]\ncommand = [\"true\"]\n";
    for (snapshot, selector, expected) in [
        (&[0xff_u8][..], "trainer", "snapshot is not UTF-8 TOML"),
        (b"not toml".as_slice(), "trainer", "snapshot is invalid"),
        (
            matrix.as_bytes(),
            "trainer",
            "does not match its manifest selector",
        ),
        (
            gang.as_bytes(),
            "other",
            "does not match its manifest selector",
        ),
    ] {
        let error = super::implementation::gang_snapshot(snapshot, selector)
            .expect_err("a snapshot that is not the named gang");
        assert_eq!(error.code, Some(ErrorCode::InvalidManifest), "{error}");
        assert_eq!(error.exit, ExitCode::Usage, "{error}");
        assert!(error.message.contains(expected), "{expected}: {error}");
    }
}
