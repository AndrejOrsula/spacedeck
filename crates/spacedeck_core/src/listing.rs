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
pub async fn list_jobs_with_run_authority(
    client: &JobClient<'_>,
    hosts: &[Host],
    scope: PollScope,
    concurrency: usize,
    retention: Retention,
    authority: Option<&TokenAuthority>,
    inventory: &[Host],
) -> JobListing {
    let mut listing = JobListing::default();

    if let Retention::Days(days) = retention
        && days > 0
    {
        let mut sweeps = Vec::with_capacity(hosts.len());
        for host in hosts {
            sweeps.push(client.prune_with_run_authority(host, days, authority, inventory));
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
    // by-host helper needs.
    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(client.poll_scoped(host, &[], scope));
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

#[cfg(test)]
mod tests {
    use super::JobRecord;
    use crate::job::{JobId, JobStatus};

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
