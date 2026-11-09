//! Tests for the `jobs` listing.

use crate::job_cmds::test_support::{FOLLOW_JOB_ID, test_host};
use clap::Parser as _;
use spacedeck::Host;
use spacedeck::jobs::JobClient;

#[test]
fn jobs_default_to_configured_retention() {
    let cli = crate::Cli::try_parse_from(["spacedeck", "jobs"]).unwrap();
    let Some(crate::Command::Jobs(args)) = cli.command else {
        panic!("expected jobs command");
    };
    assert!(!args.no_prune);
    assert_eq!(
        super::listing_retention(&args, 14),
        spacedeck::listing::Retention::Days(14)
    );
}

#[test]
fn jobs_no_prune_selects_the_skip_retention_seam() {
    let cli = crate::Cli::try_parse_from(["spacedeck", "jobs", "--no-prune"]).unwrap();
    let Some(crate::Command::Jobs(args)) = cli.command else {
        panic!("expected jobs command");
    };
    assert!(args.no_prune);
    assert_eq!(
        super::listing_retention(&args, 14),
        spacedeck::listing::Retention::Skip
    );
}

#[test]
fn an_age_cell_says_unknown_rather_than_guessing() {
    assert_eq!(super::age_column(Some(0)), "0s");
    assert_eq!(super::age_column(Some(3600)), "1h");
    assert_eq!(super::age_column(None), "-");
}

#[test]
fn job_listing_json_omits_old_optional_diagnostics_and_carries_unknown_liveness() {
    let id = spacedeck::job::JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
    let healthy = spacedeck::listing::JobRecord {
        host: "edge".to_owned(),
        job_id: id.clone(),
        tag: None,
        manifest_id: None,
        run_id: None,
        run_id_error: None,
        gang_id: None,
        status: spacedeck::job::JobStatus::Running,
        liveness_error: None,
    };
    let body = healthy.to_json();
    assert!(body.get("liveness_error").is_none(), "{body}");

    let uncertain = spacedeck::listing::JobRecord {
        liveness_error: Some("process_group_liveness_unknown".to_owned()),
        ..healthy
    };
    let body = uncertain.to_json();
    assert_eq!(body["liveness_error"], "process_group_liveness_unknown");
    assert_eq!(body["status"], "running");

    let coordinated = spacedeck::listing::JobRecord {
        run_id: Some(spacedeck::run::RunId::parse("c".repeat(64)).expect("fixture run id")),
        run_id_error: Some("run_id_mismatch".to_owned()),
        ..uncertain
    };
    let body = coordinated.to_json();
    assert_eq!(body["run_id"], "c".repeat(64));
    assert_eq!(body["run_id_error"], "run_id_mismatch");
}

/// Answers every host's capability probe, then answers `fine`'s foreign
/// read with one job and never answers `wedged`'s.
struct WedgedForeignTransport {
    calls: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    wedged_reads: std::sync::atomic::AtomicUsize,
}

impl spacedeck::transport::Transport for WedgedForeignTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        let first = {
            let mut calls = self.calls.lock().expect("wedged foreign transport lock");
            let count = calls.entry(host.name.clone()).or_default();
            *count += 1;
            *count == 1
        };
        let stdout = if first {
            format!(
                "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                host.name
            )
        } else if host.name == "wedged" {
            self.wedged_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Box::pin(std::future::pending());
        } else {
            "foreign\talice\tsd-alice\trunning\ndenied\t1\n".to_owned()
        };
        Box::pin(async move {
            Ok(spacedeck::transport::ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn an_all_users_listing_bounds_a_wedged_hosts_foreign_read() {
    // `jobs --all-users` bounded the listing per host and then awaited the
    // foreign read with no deadline, so one wedged host still hung the
    // command. The timed-out host is named as a failed read is, and the
    // answering host's foreign rows are kept.
    let transport = WedgedForeignTransport {
        calls: std::sync::Mutex::new(std::collections::HashMap::new()),
        wedged_reads: std::sync::atomic::AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let hosts = [test_host("fine"), test_host("wedged")];

    let super::ForeignScan {
        rows: foreign,
        denied,
        unread,
    } = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        super::foreign_rows(
            &client,
            &hosts,
            true,
            2,
            std::time::Duration::from_millis(200),
        ),
    )
    .await
    .expect("the per-host deadline must end the foreign read");

    assert_eq!(
        transport
            .wedged_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(denied, 1);
    assert_eq!(foreign.len(), 1, "{foreign:?}");
    assert_eq!(foreign[0].0, "fine");
    assert_eq!(foreign[0].1.owner, "alice");
    assert_eq!(foreign[0].1.job_id, "sd-alice");
    assert_eq!(unread.len(), 1, "{unread:?}");
    assert_eq!(unread[0].0, "wedged");
}

fn listed_job(
    host: &str,
    tag: Option<&str>,
    liveness_error: Option<&str>,
) -> spacedeck::listing::JobRecord {
    spacedeck::listing::JobRecord {
        host: host.to_owned(),
        job_id: spacedeck::job::JobId::parse(FOLLOW_JOB_ID).expect("fixture id"),
        tag: tag.map(str::to_owned),
        manifest_id: None,
        run_id: None,
        run_id_error: None,
        gang_id: None,
        status: spacedeck::job::JobStatus::Running,
        liveness_error: liveness_error.map(str::to_owned),
    }
}

/// An hour after the fixture job was submitted.
fn an_hour_on() -> u64 {
    spacedeck::job::JobId::parse(FOLLOW_JOB_ID)
        .expect("fixture id")
        .submitted_at_ms()
        .expect("a fixture id carries its time")
        + 3_600_000
}

#[test]
fn a_human_listing_shows_every_job_then_every_gap() {
    // The table: this user's jobs, an uncertain one flagged under its row,
    // then another user's, dated only when its id decodes as one of ours.
    // Under it, each way the listing is incomplete, said out loud.
    let rows = [
        listed_job(
            "edge",
            Some("train"),
            Some("process_group_liveness_unknown"),
        ),
        listed_job("queue3", None, None),
    ];
    let foreign = [
        (
            "queue4".to_owned(),
            spacedeck::launch::ForeignJob {
                owner: "other".to_owned(),
                job_id: FOLLOW_JOB_ID.to_owned(),
                status: "running".to_owned(),
            },
        ),
        (
            "queue4".to_owned(),
            spacedeck::launch::ForeignJob {
                owner: "other".to_owned(),
                job_id: "not-a-job-id".to_owned(),
                status: "queued".to_owned(),
            },
        ),
    ];
    let unreachable = [spacedeck::listing::UnreachableHost {
        host: "queue6".to_owned(),
        error: "could not reach queue6: connection refused".to_owned(),
        retryable: true,
    }];

    let lines = super::job_listing_lines(false, &rows, &foreign, 1, &unreachable, 4, an_hour_on());

    assert_eq!(
        lines,
        [
            "JOB ID                         HOST          STATUS       AGE  TAG",
            "sd-01M0Q9KG24AKFRJAP7M14T8P3F  edge          running       1h  train",
            "  liveness unknown: process_group_liveness_unknown",
            "sd-01M0Q9KG24AKFRJAP7M14T8P3F  queue3        running       1h  -",
            "sd-01M0Q9KG24AKFRJAP7M14T8P3F  queue4        running       1h  (user other)",
            "not-a-job-id                   queue4        queued         -  (user other)",
            "1 home directory could not be read; other users may have jobs here",
            "1 of 4 host(s) unreachable; their jobs are not listed",
            "  queue6: could not reach queue6: connection refused",
        ],
        "{lines:#?}"
    );
}

#[test]
fn an_empty_human_listing_says_what_it_did_not_look_at() {
    let none: [spacedeck::listing::JobRecord; 0] = [];
    let active = super::job_listing_lines(false, &none, &[], 0, &[], 2, 0);
    assert_eq!(
        active,
        ["no active jobs (finished ones are listed by `jobs --all`)"]
    );
    let all = super::job_listing_lines(true, &none, &[], 0, &[], 2, 0);
    assert_eq!(all, ["no jobs"]);
    // Nothing to list is still an answer when no host was asked.
    let asked_nobody = super::job_listing_lines(true, &none, &[], 0, &[], 0, 0);
    assert_eq!(asked_nobody, ["no jobs"]);

    // Another user's job alone still gets the header over it; unreadable
    // homes are counted in the plural.
    let foreign = [(
        "queue4".to_owned(),
        spacedeck::launch::ForeignJob {
            owner: "other".to_owned(),
            job_id: "not-a-job-id".to_owned(),
            status: "running".to_owned(),
        },
    )];
    let lines = super::job_listing_lines(true, &none, &foreign, 2, &[], 2, 0);
    assert_eq!(
        lines,
        [
            "no jobs",
            "JOB ID                         HOST          STATUS       AGE  TAG",
            "not-a-job-id                   queue4        running        -  (user other)",
            "2 home directories could not be read; other users may have jobs here",
        ],
        "{lines:#?}"
    );
}

#[test]
fn a_human_listing_that_reached_no_host_claims_no_empty_fleet() {
    // Every host unreachable: the unreachable lines are the whole report.
    // One host answering is an answer, empty or not, for that host alone.
    let none: [spacedeck::listing::JobRecord; 0] = [];
    let down = |host: &str| spacedeck::listing::UnreachableHost {
        host: host.to_owned(),
        error: format!("could not reach {host}: timed out"),
        retryable: true,
    };
    let both = [down("ghost1"), down("ghost2")];
    assert_eq!(
        super::job_listing_lines(false, &none, &[], 0, &both, 2, 0),
        [
            "2 of 2 host(s) unreachable; their jobs are not listed",
            "  ghost1: could not reach ghost1: timed out",
            "  ghost2: could not reach ghost2: timed out",
        ]
    );
    assert_eq!(
        super::job_listing_lines(false, &none, &[], 0, &both[..1], 2, 0),
        [
            "no active jobs (finished ones are listed by `jobs --all`)",
            "1 of 2 host(s) unreachable; their jobs are not listed",
            "  ghost1: could not reach ghost1: timed out",
        ]
    );
}
