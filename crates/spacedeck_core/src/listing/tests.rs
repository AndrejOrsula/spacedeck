use super::{JobRecord, UnreachableHost};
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
        strict_runner: false,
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
    // Named with the deadline it ran out of, and retryable: what was
    // abandoned is a read.
    assert_eq!(
        listing.unreachable,
        [UnreachableHost {
            host: "wedged".to_owned(),
            error: "read on wedged did not finish within its 3000 ms deadline".to_owned(),
            retryable: true,
        }],
        "{listing:?}"
    );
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
    // the host still answers its poll, and the other host's rows stay. A
    // host that is down fails both, and is named once, as unreachable.
    let transport = WedgedSweep {
        inner: crate::transport::LocalTransport::new().with_unreachable("sweep-down"),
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
    let hosts = [fine.clone(), host("sweep"), host("sweep-down")];

    let listing = tokio::time::timeout(
        Duration::from_secs(30),
        super::list_jobs_within(
            &client,
            &hosts,
            crate::launch::PollScope::All,
            3,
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
    assert_eq!(
        listing.unreachable,
        [UnreachableHost {
            host: "sweep-down".to_owned(),
            error: "could not reach sweep-down: simulated unreachable host".to_owned(),
            retryable: true,
        }],
        "{listing:?}"
    );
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

/// Fails every host in its own way: `down` never connects, `locked` refuses
/// the credentials, and `refusing` answers its capability probe and then
/// fails the poll on the target. No host runs a shell.
struct Unpollable {
    refusing_calls: AtomicUsize,
}

impl crate::transport::Transport for Unpollable {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        let outcome = match host.name.as_str() {
            "down" => Err(crate::transport::TransportError::Unreachable {
                host: host.name.clone(),
                message: "connection refused".to_owned(),
            }),
            "locked" => Err(crate::transport::TransportError::AuthFailed {
                host: host.name.clone(),
                message: "publickey".to_owned(),
            }),
            _ if self.refusing_calls.fetch_add(1, Ordering::SeqCst) == 0 => {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: format!(
                        "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                        host.name
                    ),
                    stderr: String::new(),
                    truncated: false,
                })
            }
            _ => Ok(crate::transport::ExecOutcome {
                exit: Some(1),
                stdout: String::new(),
                stderr: "permission denied\n".to_owned(),
                truncated: false,
            }),
        };
        Box::pin(std::future::ready(outcome))
    }
}

#[tokio::test]
async fn a_listing_names_each_host_it_could_not_poll_and_whether_to_ask_again() {
    // A listing names its incomplete reads. A count told a reader
    // that two of three hosts were missing and not which two or why, so a
    // flaky host and a revoked key read the same. Each row carries the
    // failure's own sentence and the transport's verdict on a retry: only
    // a host that never connected is worth asking again; refused
    // credentials and a target that answered with a failure are not.
    let transport = Unpollable {
        refusing_calls: AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("down"), host("locked"), host("refusing")];

    let listing = super::list_jobs_within(
        &client,
        &hosts,
        crate::launch::PollScope::Active,
        3,
        super::Retention::Skip,
        None,
        &hosts,
        Duration::ZERO,
    )
    .await;

    assert!(listing.rows.is_empty(), "{listing:?}");
    assert_eq!(
        listing.unreachable,
        [
            UnreachableHost {
                host: "down".to_owned(),
                error: "could not reach down: connection refused".to_owned(),
                retryable: true,
            },
            UnreachableHost {
                host: "locked".to_owned(),
                error: "authentication failed for locked: publickey".to_owned(),
                retryable: false,
            },
            UnreachableHost {
                host: "refusing".to_owned(),
                error: "poll on refusing failed with exit 1: permission denied".to_owned(),
                retryable: false,
            },
        ],
        "{listing:?}"
    );
}

#[tokio::test]
async fn retention_turned_off_asks_no_host_to_sweep() {
    // `Days(0)` is the operator turning retention off, so no host is sent a
    // sweep and none can be named for failing one. Every host here fails
    // any command it is sent; `refusing` also counts them.
    let transport = Unpollable {
        refusing_calls: AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("down"), host("locked"), host("refusing")];

    let failed = super::sweep_retention(
        &client,
        &hosts,
        3,
        super::Retention::Days(0),
        None,
        &hosts,
        Duration::ZERO,
    )
    .await;

    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(transport.refusing_calls.load(Ordering::SeqCst), 0);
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

#[test]
fn an_unreachable_host_is_sent_as_its_name_its_sentence_and_its_retry_verdict() {
    // `jobs --json` and `GET /api/v1/jobs` name each host they could
    // not poll with this one row, so the two faces cannot drift. Two hosts
    // with opposite verdicts, so neither value of `retryable` can be a
    // constant.
    let down = UnreachableHost {
        host: "down".to_owned(),
        error: "could not reach down: connection refused".to_owned(),
        retryable: true,
    };
    let locked = UnreachableHost {
        host: "locked".to_owned(),
        error: "authentication failed for locked: publickey".to_owned(),
        retryable: false,
    };
    assert_eq!(
        down.to_json(),
        serde_json::json!({
            "host": "down",
            "error": "could not reach down: connection refused",
            "retryable": true,
        })
    );
    assert_eq!(
        locked.to_json(),
        serde_json::json!({
            "host": "locked",
            "error": "authentication failed for locked: publickey",
            "retryable": false,
        })
    );
}
