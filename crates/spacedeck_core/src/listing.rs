//! One answer to "what is running on this fleet", for every face.
//!
//! The CLI, the MCP tool, the HTTP route and the cockpit each fanned out over
//! the hosts, reconciled the observations and built rows of their own, and by
//! the time an audit read all four they had already diverged: the CLI dropped
//! jobs that had reached a terminal state and sorted by id, the HTTP route did
//! neither, and the cockpit paid one extra round trip per job to read a
//! `meta.json` whose fields the poll line already carries. Same fleet, same
//! instant, different answers depending on which face asked — and an agent and
//! a human comparing notes would both have been right.
//!
//! Retention is here for the same reason. The architecture says finished
//! job directories are collected "on next contact — the next `submit` or
//! `jobs`", and only the CLI ever collected them; an operator who drives the
//! fleet from the cockpit or through an agent kept every job directory, and
//! every job directory holds the mode-0600 `env` file that the retention window
//! is what bounds. The sweep belongs to the listing, not to the face.

use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::JobClient;
use crate::launch::PollScope;
use crate::token::TokenAuthority;

/// One job, as every face reports it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JobRecord {
    /// Inventory name of the host running it.
    pub host: String,
    /// The job's id.
    pub job_id: JobId,
    /// Coordinated manifest run identity, when reported from valid v2
    /// metadata by the batched poll.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<crate::run::RunId>,
    /// Why a coordinated run identity could not be established from v2
    /// metadata. Legacy v1 records leave this absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id_error: Option<String>,
    /// The label the manifest gave it, if any.
    pub tag: Option<String>,
    /// The manifest that produced it, if any.
    pub manifest_id: Option<String>,
    /// The gang it belongs to, if any.
    pub gang_id: Option<String>,
    /// Its state, reconciled against the host's boot id.
    pub status: JobStatus,
    /// Why process liveness could not be proven for this observation, when
    /// the target supplied a complete uncertain poll.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_error: Option<String>,
}

impl JobRecord {
    /// The row as `jobs --json` and `GET /api/v1/jobs` both send it.
    ///
    /// One builder for both faces: the HTTP route used to build its own and
    /// had dropped `run_id_error`, which the CLI row carried. This shape is a
    /// wire contract (the status as its display word, the optional
    /// diagnostics omitted when absent), not the serde form of the struct.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        let mut body = serde_json::json!({
            "job_id": self.job_id,
            "host": self.host,
            "tag": self.tag,
            "manifest_id": self.manifest_id,
            "gang_id": self.gang_id,
            "status": self.status.to_string(),
        });
        // Liveness uncertainty is evidence about this row, not a host-wide
        // failure. Keep it additive and omit it for old/healthy observations
        // so readers that compare the historical shape still see the same
        // object.
        if let Some(error) = self.liveness_error.as_deref() {
            body["liveness_error"] = serde_json::json!(error);
        }
        if let Some(run_id) = self.run_id.as_ref() {
            body["run_id"] = serde_json::json!(run_id.as_str());
        }
        if let Some(error) = self.run_id_error.as_deref() {
            body["run_id_error"] = serde_json::json!(error);
        }
        body
    }
}

/// What one listing found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobListing {
    /// The jobs, sorted by id — which is a ULID, so that is also by age.
    pub rows: Vec<JobRecord>,
    /// How many hosts could not be polled.
    ///
    /// Counted rather than merely skipped: without it, a fleet where nine
    /// machines are unreachable answers with a short list that looks complete.
    pub unreachable: usize,
    /// Hosts whose retention sweep failed, when one was asked for.
    ///
    /// A prune that has been failing on one host for a month means the window
    /// that bounds a forwarded secret's life at rest does not exist there, and
    /// nothing said so.
    pub prune_failed: Vec<String>,
}

/// Whether a listing also collects what the retention window has released.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    /// Do not sweep. For the poll inside a drain, which runs every second.
    Skip,
    /// Sweep job directories finished more than this many days ago.
    ///
    /// Zero means the operator turned retention off, and nothing is swept.
    Days(u32),
}

/// Every job the fleet is running, or has run, in one answer.
///
/// `scope` decides which: [`PollScope::Active`] reads each host's active index
/// — an index, not a glob, so a host with thousands of finished job directories
/// costs one read — and [`PollScope::All`] walks the directories themselves.
///
/// A job that is in the active index but has already reached a terminal state
/// is dropped under `Active` and kept under `All`. That is not a filter applied
/// to the answer for tidiness: `Active` means "what is running", and a job that
/// exited a moment before the poll is not.
pub async fn list_jobs(
    client: &JobClient<'_>,
    hosts: &[Host],
    scope: PollScope,
    concurrency: usize,
    retention: Retention,
) -> JobListing {
    list_jobs_with_run_authority(client, hosts, scope, concurrency, retention, None, hosts).await
}

/// Every job the fleet is running, or has run, in one answer, with coordinated
/// retention authorized against the caller's configured token authority.
///
/// `hosts` selects which hosts to list. `inventory` remains the full inventory
/// used to validate run membership, even when the listing is narrowed. A
/// retention sweep is best-effort and reports failures through
/// [`JobListing::prune_failed`]. `Retention::Skip` and `Retention::Days(0)` do
/// not contact the authority or sweep any host.
///
/// Each host's poll is unbounded here; a face uses [`list_jobs_within`] with
/// its configured `telemetry_timeout`.
pub async fn list_jobs_with_run_authority(
    client: &JobClient<'_>,
    hosts: &[Host],
    scope: PollScope,
    concurrency: usize,
    retention: Retention,
    authority: Option<&TokenAuthority>,
    inventory: &[Host],
) -> JobListing {
    list_jobs_within(
        client,
        hosts,
        scope,
        concurrency,
        retention,
        authority,
        inventory,
        std::time::Duration::ZERO,
    )
    .await
}

/// [`list_jobs_with_run_authority`], with each host's poll bounded by
/// `deadline`.
///
/// The transport waits for a channel to close and has no bound of its own, so
/// one host whose SSH connects but whose shell never answers held the whole
/// listing — and `jobs` on every face behind it — forever. The bound covers the
/// poll's connection, a cold capability probe and the read itself, as it does
/// for session listing ([`crate::ops::sessions`]); every face passes the
/// configured `telemetry_timeout`. A host that runs out of time is counted in
/// [`JobListing::unreachable`], exactly as a host whose poll failed.
/// The poll is read-only, so abandoning it leaves nothing half-done.
/// `Duration::ZERO` means no bound.
///
/// Each host's retention sweep is bounded by the same `deadline`, so a host
/// whose prune wedges no longer holds every listing that asked for retention.
/// Abandoning a sweep leaves no state the next sweep cannot finish: candidate
/// scans, metadata reads and polls are reads; the sidecar CAS is a
/// length-framed, locked, atomic replace that either lands or does not, and a
/// permit already released is accepted again without a second transition;
/// each deletion rechecks age, active index, ended marker and identity on the
/// target, and runs only after its permit is durably released. The abandoned
/// work may still finish on the target. A timed-out sweep is
/// [`crate::transport::TransportError::TimedOut`], named in
/// [`JobListing::prune_failed`] unless the host's poll fails too (it is then
/// counted in [`JobListing::unreachable`] alone), and the listing proceeds to
/// its poll.
#[allow(clippy::too_many_arguments)]
pub async fn list_jobs_within(
    client: &JobClient<'_>,
    hosts: &[Host],
    scope: PollScope,
    concurrency: usize,
    retention: Retention,
    authority: Option<&TokenAuthority>,
    inventory: &[Host],
    deadline: std::time::Duration,
) -> JobListing {
    let mut listing = JobListing::default();

    if let Retention::Days(days) = retention
        && days > 0
    {
        let mut sweeps = Vec::with_capacity(hosts.len());
        for host in hosts {
            sweeps.push(sweep_within(
                &host.name,
                deadline,
                client.prune_with_run_authority(host, days, authority, inventory),
            ));
        }
        for (host, outcome) in hosts
            .iter()
            .zip(crate::fanout::buffered(sweeps, concurrency).await)
        {
            if outcome.is_err() {
                listing.prune_failed.push(host.name.clone());
            }
        }
    }

    // Fanned out with a bound, never walked: a fleet with nine unreachable
    // hosts paid nine connect timeouts in a row, one after another, on every
    // refresh. The futures are built in a loop rather than by `map` because a
    // closure borrowing `client` cannot satisfy the higher-ranked bound the
    // by-host helper needs. Each poll is bounded on its own, so a wedged host
    // costs one deadline rather than the whole answer.
    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(crate::transport::within(
            &host.name,
            deadline,
            client.poll_scoped(host, &[], scope),
        ));
    }
    let reports = crate::fanout::buffered(polls, concurrency).await;

    for (host, report) in hosts.iter().zip(reports) {
        let Ok(report) = report else {
            listing.unreachable += 1;
            // A host that could not be polled could not be pruned either, and
            // it is already counted as unreachable. Reporting it again as a
            // failed prune printed one retention warning per down host — sixty
            // on a sixty-host fleet — about a sweep nobody could have run,
            // above a listing that already says the host was not reached.
            listing.prune_failed.retain(|name| name != &host.name);
            continue;
        };
        for observation in &report.jobs {
            let status = observation.reconcile(&report.boot_id);
            if scope == PollScope::Active && status.is_terminal() {
                continue;
            }
            // Every field here is on the poll line already. Reading `meta.json`
            // for the label — which the cockpit did — costs one round trip per
            // job: sixteen jobs on a loopback host took 1.10 s against a 0.15 s
            // baseline, and the whole argument is that a host costs the
            // same whatever it is running.
            listing.rows.push(JobRecord {
                host: host.name.clone(),
                job_id: observation.id.clone(),
                run_id: observation.run_id.clone(),
                run_id_error: observation.run_id_error.clone(),
                tag: observation.tag.clone(),
                manifest_id: observation.manifest.clone(),
                gang_id: observation.gang.clone(),
                status,
                liveness_error: observation.liveness_error.clone(),
            });
        }
    }

    // By id, which is a ULID: sortable, and therefore by submission time. Two
    // faces sorted and two did not, so the same fleet answered in two orders.
    listing.rows.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    listing
}

/// Awaits one host's retention sweep, abandoning it after `deadline`.
///
/// Not [`crate::transport::within`]: that bound reports a retryable
/// `ReadTimedOut` and is reserved for reads. An abandoned sweep may still be
/// running on the target, so the elapsed bound is the command timeout,
/// [`crate::transport::TransportError::TimedOut`], which is not retryable.
/// `Duration::ZERO` means no bound.
async fn sweep_within(
    host: &str,
    deadline: std::time::Duration,
    sweep: impl Future<Output = Result<usize, crate::jobs::JobClientError>>,
) -> Result<usize, crate::jobs::JobClientError> {
    if deadline.is_zero() {
        return sweep.await;
    }
    match tokio::time::timeout(deadline, sweep).await {
        Ok(outcome) => outcome,
        Err(_) => Err(crate::jobs::JobClientError::Transport(
            crate::transport::TransportError::TimedOut {
                host: host.to_owned(),
                timeout_ms: u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX),
            },
        )),
    }
}

#[cfg(test)]
mod tests {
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
                .is_some_and(|script| {
                    String::from_utf8_lossy(&script).contains("prune-candidates-v1")
                });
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
}
