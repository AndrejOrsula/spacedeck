use super::JobRecord;
use crate::job::{JobId, JobStatus};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// The real shell for every host but `wedged`, whose execs never finish: an
/// SSH session that connected to a machine whose shell never answers. The
/// wedged host's execs are counted, so a test can tell that it was asked
/// and abandoned rather than skipped.
struct Wedged {
    inner: crate::transport::LocalTransport,
    wedged_calls: AtomicUsize,
}

impl crate::transport::Transport for Wedged {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        if host.name == "wedged" {
            self.wedged_calls.fetch_add(1, Ordering::SeqCst);
            return Box::pin(std::future::pending());
        }
        self.inner.exec(host, command, stdin)
    }
}

fn host(name: &str) -> crate::Host {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-listing-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    crate::Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: true,
        strict_gpu: false,
        path: None,
        state_root: Some(root.to_string_lossy().into_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

#[tokio::test]
async fn a_wedged_host_is_counted_unreachable_at_the_deadline_not_waited_for() {
    // Job listing had no per-host bound: one host whose SSH connects but
    // whose shell never answers held `jobs` on the CLI, the server and the
    // cockpit forever. With the bound it is the same unanswered host a
    // failed poll produces, and the answering host's rows are kept.
    let transport = Wedged {
        inner: crate::transport::LocalTransport::new(),
        wedged_calls: AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let fine = host("fine");
    let job = client
        .submit(
            &fine,
            &crate::jobs::SubmitRequest {
                command: crate::manifest::RenderedCommand::Argv(vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    "exit 0".to_owned(),
                ]),
                log_cap_bytes: 0,
                ..crate::jobs::SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let hosts = [fine.clone(), host("wedged")];

    let listing = tokio::time::timeout(
        Duration::from_secs(30),
        super::list_jobs_within(
            &client,
            &hosts,
            crate::launch::PollScope::All,
            2,
            super::Retention::Skip,
            None,
            &hosts,
            // Wide enough for the answering host under a loaded parallel
            // suite; the wedged host proves the bound either way.
            Duration::from_secs(3),
        ),
    )
    .await
    .expect("a 3 s per-host deadline must end the listing");

    assert!(transport.wedged_calls.load(Ordering::SeqCst) > 0);
    assert_eq!(listing.unreachable, 1, "{listing:?}");
    assert!(listing.prune_failed.is_empty(), "{listing:?}");
    assert_eq!(listing.rows.len(), 1, "{listing:?}");
    assert_eq!(listing.rows[0].host, "fine");
    assert_eq!(listing.rows[0].job_id, job);
}

/// The real shell for every exec but `sweep`'s retention-candidate scan,
/// which never finishes: a host whose poll answers but whose prune wedges
/// (a hung `find` under a stale mount). Those scans are counted.
struct WedgedSweep {
    inner: crate::transport::LocalTransport,
    wedged_scans: AtomicUsize,
}

impl crate::transport::Transport for WedgedSweep {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        use base64::Engine as _;

        let scan = command
            .split_whitespace()
            .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
            .and_then(|encoded| {
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .ok()
            })
            .is_some_and(|script| String::from_utf8_lossy(&script).contains("prune-candidates-v1"));
        if host.name == "sweep" && scan {
            self.wedged_scans.fetch_add(1, Ordering::SeqCst);
            return Box::pin(std::future::pending());
        }
        self.inner.exec(host, command, stdin)
    }
}

#[tokio::test]
async fn a_wedged_retention_sweep_is_reported_at_the_deadline_and_the_listing_proceeds() {
    // The sweep ran unbounded before the bounded poll, so one host whose
    // prune never answered held every face's `jobs` that asked for
    // retention. With the bound the sweep is a named retention failure,
    // the host still answers its poll, and the other host's rows stay.
    let transport = WedgedSweep {
        inner: crate::transport::LocalTransport::new(),
        wedged_scans: AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let fine = host("sweep-fine");
    let job = client
        .submit(
            &fine,
            &crate::jobs::SubmitRequest {
                command: crate::manifest::RenderedCommand::Argv(vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    "exit 0".to_owned(),
                ]),
                log_cap_bytes: 0,
                ..crate::jobs::SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let hosts = [fine.clone(), host("sweep")];

    let listing = tokio::time::timeout(
        Duration::from_secs(30),
        super::list_jobs_within(
            &client,
            &hosts,
            crate::launch::PollScope::All,
            2,
            super::Retention::Days(7),
            None,
            &hosts,
            // Wide enough for the answering host's sweep and poll under a
            // loaded parallel suite; the wedged sweep proves the bound.
            Duration::from_secs(3),
        ),
    )
    .await
    .expect("a 3 s per-host deadline must end a wedged retention sweep");

    assert!(transport.wedged_scans.load(Ordering::SeqCst) > 0);
    assert_eq!(listing.prune_failed, ["sweep"], "{listing:?}");
    assert_eq!(listing.unreachable, 0, "{listing:?}");
    assert_eq!(listing.rows.len(), 1, "{listing:?}");
    assert_eq!(listing.rows[0].host, "sweep-fine");
    assert_eq!(listing.rows[0].job_id, job);

    // The elapsed bound is a command timeout, never a retryable read
    // deadline: the abandoned sweep may still be mutating the target.
    let elapsed = super::sweep_within(
        "sweep",
        Duration::from_millis(1),
        std::future::pending::<Result<usize, crate::jobs::JobClientError>>(),
    )
    .await;
    assert!(
        matches!(
            elapsed,
            Err(crate::jobs::JobClientError::Transport(
                crate::transport::TransportError::TimedOut { ref host, timeout_ms: 1 }
            )) if host == "sweep"
        ),
        "{elapsed:?}"
    );
}

#[test]
fn legacy_job_record_serialization_omits_run_identity_fields() {
    let record = JobRecord {
        host: "edge".to_owned(),
        job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest_id: None,
        gang_id: None,
        status: JobStatus::Running,
        liveness_error: None,
    };
    let value = serde_json::to_value(record).unwrap();
    assert!(value.get("run_id").is_none());
    assert!(value.get("run_id_error").is_none());
}

#[test]
fn coordinated_job_record_serializes_its_run_id_and_diagnostic() {
    let run_id = crate::run::RunId::parse(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    let record = JobRecord {
        host: "edge".to_owned(),
        job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        run_id: Some(run_id.clone()),
        run_id_error: None,
        tag: None,
        manifest_id: Some("sweep".to_owned()),
        gang_id: None,
        status: JobStatus::Running,
        liveness_error: None,
    };
    let value = serde_json::to_value(record).unwrap();
    assert_eq!(
        value.get("run_id").and_then(serde_json::Value::as_str),
        Some(run_id.as_str())
    );
    assert!(value.get("run_id_error").is_none());

    let diagnostic = JobRecord {
        host: "edge".to_owned(),
        job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTEF").unwrap(),
        run_id: None,
        run_id_error: Some("coordinated metadata is missing run_id".to_owned()),
        tag: None,
        manifest_id: Some("sweep".to_owned()),
        gang_id: None,
        status: JobStatus::Running,
        liveness_error: None,
    };
    let value = serde_json::to_value(diagnostic).unwrap();
    assert!(value.get("run_id").is_none());
    assert_eq!(
        value
            .get("run_id_error")
            .and_then(serde_json::Value::as_str),
        Some("coordinated metadata is missing run_id")
    );
}
