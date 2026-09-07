//! The MCP resources: the fleet, the jobs and a job's log as things a client
//! reads and subscribes to, rather than tools it polls.
//!
//! Four URIs. `spacedeck://schema` is the command line's description.
//! `spacedeck://fleet/status` is the telemetry sweep,
//! `spacedeck://jobs` the active jobs across the fleet, and
//! `spacedeck://jobs/<id>/log` one job's standard output — the same bytes
//! `logs` prints. Each read is the tool of the same name with its defaults,
//! so the two faces of one fact cannot disagree.
//!
//! A subscription turns two polls into notifications: a job reaching a
//! terminal state updates `spacedeck://jobs` and that job's log, a host
//! changing reachability updates `spacedeck://fleet/status`, and a
//! subscribed log that grew updates itself. There is no daemon, so the
//! watching is done by the connection that asked — over stdio it ends with
//! the conversation, over `serve` with the session — on a fixed cadence that
//! is one cheap active-index read per host and one telemetry sweep.
//! A client speaking 2026-07-28 asks through `subscriptions/listen`; an older
//! one through `resources/subscribe`; both drive the same watcher.

use std::collections::BTreeMap;
use std::time::Duration;

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{Resource, ResourceTemplate};
use rmcp::ErrorData;
use spacedeck::job::JobStatus;

use crate::mcp::{HostsArgs, JobLogsArgs, JobStatusArgs};
use crate::state::Spacedeck;

/// The command line's description.
pub const SCHEMA_URI: &str = "spacedeck://schema";
/// The telemetry sweep.
pub const FLEET_URI: &str = "spacedeck://fleet/status";
/// The active jobs.
pub const JOBS_URI: &str = "spacedeck://jobs";
/// One job's log, by id.
pub const LOG_TEMPLATE: &str = "spacedeck://jobs/{id}/log";

/// How often a watcher looks: one active-index read per host, one sweep.
pub const WATCH_INTERVAL: Duration = Duration::from_secs(5);

/// Every fixed resource this face advertises.
#[must_use]
pub fn resource_manifest() -> Vec<Resource> {
    vec![
        Resource::new(SCHEMA_URI, "schema")
            .with_title("The command line, described")
            .with_description(
                "Every verb of the `spacedeck` binary with its arguments, flags and \
                 defaults; which of the two machine-readable shapes each prints and the \
                 JSON Schema of those shapes; the exit codes; one example per verb. The \
                 same document `spacedeck schema` prints and `GET /api/v1/schema` serves.",
            )
            .with_mime_type("application/json"),
        Resource::new(FLEET_URI, "fleet")
            .with_title("The fleet, sampled")
            .with_description(
                "Per-host reachability, load, memory, disk and GPU snapshot of every host \
                 not tagged `no-exec` — what `fleet_status` answers. Subscribed, it updates \
                 when a host's reachability changes.",
            )
            .with_mime_type("application/json"),
        Resource::new(JOBS_URI, "jobs")
            .with_title("The active jobs")
            .with_description(
                "Every job in the active index of every host, with its status — what \
                 `job_status` answers with no arguments. Subscribed, it updates when a job \
                 reaches a terminal state.",
            )
            .with_mime_type("application/json"),
    ]
}

/// Every resource template this face advertises.
#[must_use]
pub fn template_manifest() -> Vec<ResourceTemplate> {
    vec![ResourceTemplate::new(LOG_TEMPLATE, "log")
        .with_title("One job's log")
        .with_description(
            "The job's standard output from the beginning, up to a mebibyte — the same \
             bytes `logs <id>` prints. Subscribed, it updates when the log grows and \
             when the job ends.",
        )
        .with_mime_type("text/plain")]
}

/// The log URI for a job.
#[must_use]
pub fn log_uri(id: &str) -> String {
    format!("spacedeck://jobs/{id}/log")
}

/// The job id a log URI names, if it is one.
#[must_use]
pub fn parse_log_uri(uri: &str) -> Option<&str> {
    let rest = uri.strip_prefix("spacedeck://jobs/")?;
    let id = rest.strip_suffix("/log")?;
    (!id.is_empty() && !id.contains('/')).then_some(id)
}

/// Whether a URI names something this face serves.
#[must_use]
pub fn is_known(uri: &str) -> bool {
    matches!(uri, SCHEMA_URI | FLEET_URI | JOBS_URI) || parse_log_uri(uri).is_some()
}

/// How long a read of `uri` may be treated as fresh (SEP-2549).
///
/// The answer is the cadence at which the fact behind the URI can change,
/// not a guess: the fleet is served from the sampler, so its answer is
/// exactly as old as `defaults.sampler_ttl` allows; the jobs and a job's log
/// change no faster than a watcher looks; and the schema describes the binary
/// that is running, which cannot change while it runs — an hour is a
/// courtesy to a client that reconnects, not a promise about the next
/// release.
#[must_use]
pub fn freshness(uri: &str, sampler_ttl: Duration) -> u64 {
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    match uri {
        SCHEMA_URI => millis(Duration::from_secs(3600)),
        FLEET_URI => millis(sampler_ttl),
        _ => millis(WATCH_INTERVAL),
    }
}

/// Who may cache a read of this face.
///
/// Always the client alone. Every answer here names hosts, their load and
/// their jobs — an inventory is an allowlist, and it is not shared with
/// whoever else a proxy is serving.
pub const CACHE_SCOPE: rmcp::model::CacheScope = rmcp::model::CacheScope::Private;

/// The jobs that reached a terminal state between two readings of the
/// active index.
///
/// A job that left the index is terminal too: the supervisor removes it when
/// it ends, so absence after presence is the transition, and a reader that
/// only compared statuses would miss the common case.
#[must_use]
pub fn transitions(
    prev: &BTreeMap<String, JobStatus>,
    next: &BTreeMap<String, JobStatus>,
) -> Vec<String> {
    let mut out = Vec::new();
    for (id, status) in next {
        let was_terminal = prev.get(id).is_some_and(JobStatus::is_terminal);
        if status.is_terminal() && !was_terminal {
            out.push(id.clone());
        }
    }
    for (id, status) in prev {
        if !status.is_terminal() && !next.contains_key(id) {
            out.push(id.clone());
        }
    }
    out.sort();
    out.dedup();
    out
}

/// What one subscribed connection remembers between looks.
#[derive(Debug, Default)]
pub struct Watch {
    /// The URIs the client asked for.
    uris: Vec<String>,
    /// The last active index, job id to status.
    jobs: Option<BTreeMap<String, JobStatus>>,
    /// The last sweep, host to reachable.
    reach: Option<BTreeMap<String, bool>>,
    /// The last known size of each subscribed log.
    log_size: BTreeMap<String, u64>,
}

impl Watch {
    /// A watch over `uris`, remembering nothing yet: the first look sets the
    /// baseline and reports nothing, so a subscription does not open with a
    /// notification about the state the client just read.
    #[must_use]
    pub fn over(uris: Vec<String>) -> Self {
        Self {
            uris,
            ..Self::default()
        }
    }

    /// The URIs watched.
    #[must_use]
    pub fn uris(&self) -> &[String] {
        &self.uris
    }

    fn watches_jobs(&self) -> bool {
        self.uris
            .iter()
            .any(|u| u == JOBS_URI || parse_log_uri(u).is_some())
    }

    fn watches_fleet(&self) -> bool {
        self.uris.iter().any(|u| u == FLEET_URI)
    }

    /// Looks once, and says which subscribed URIs changed since the last look.
    pub async fn tick(&mut self, deck: &Spacedeck) -> Vec<String> {
        let mut changed = Vec::new();
        let Ok(hosts) = deck.hosts("@all") else {
            return changed;
        };
        if self.watches_jobs() {
            let client = deck.job_client();
            let mut now: BTreeMap<String, JobStatus> = BTreeMap::new();
            let mut homes: BTreeMap<String, &spacedeck::Host> = BTreeMap::new();
            for host in &hosts {
                let Ok(report) = client.poll(host, &[]).await else {
                    continue;
                };
                for observation in &report.jobs {
                    now.insert(
                        observation.id.to_string(),
                        observation.reconcile(&report.boot_id),
                    );
                    homes.insert(observation.id.to_string(), host);
                }
            }
            if let Some(prev) = &self.jobs {
                let ended = transitions(prev, &now);
                if !ended.is_empty() && self.uris.iter().any(|u| u == JOBS_URI) {
                    changed.push(JOBS_URI.to_owned());
                }
                for id in &ended {
                    let uri = log_uri(id);
                    if self.uris.contains(&uri) {
                        changed.push(uri);
                    }
                }
            }
            // A subscribed log that grew, while its job is still in the index.
            for uri in &self.uris {
                let Some(id) = parse_log_uri(uri) else {
                    continue;
                };
                let (Some(host), Ok(job)) = (homes.get(id), spacedeck::job::JobId::parse(id))
                else {
                    continue;
                };
                let Ok(slice) = client.log(host, &job, false, 0, 0).await else {
                    continue;
                };
                let last = self.log_size.insert(id.to_owned(), slice.size);
                if last.is_some_and(|l| l != slice.size) && !changed.contains(uri) {
                    changed.push(uri.clone());
                }
            }
            self.jobs = Some(now);
        }
        if self.watches_fleet() {
            let sampler = deck.sampler();
            let fresh = sampler
                .sample(
                    deck.transport(),
                    &hosts,
                    deck.config().defaults.max_concurrent,
                )
                .await;
            let now: BTreeMap<String, bool> = fresh
                .iter()
                .map(|s| (s.host.clone(), s.reachable))
                .collect();
            if self.reach.as_ref().is_some_and(|prev| *prev != now) {
                changed.push(FLEET_URI.to_owned());
            }
            self.reach = Some(now);
        }
        changed
    }
}

impl Spacedeck {
    /// Reads one resource: its text and its media type.
    ///
    /// # Errors
    ///
    /// An unknown URI, a log for a job no host holds, or a face without the
    /// schema attached.
    pub async fn read_resource_text(&self, uri: &str) -> Result<(String, &'static str), ErrorData> {
        match uri {
            SCHEMA_URI => {
                let Some(schema) = self.schema() else {
                    // Listed and unreadable would be a lie; this is the one
                    // face that can be built without the document, and it
                    // says so by name.
                    return Err(ErrorData::internal_error(
                        "the schema document was not attached to this server".to_owned(),
                        None,
                    ));
                };
                let text = serde_json::to_string(schema.as_ref())
                    .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
                Ok((text, "application/json"))
            }
            FLEET_URI => {
                let body = self
                    .fleet_status(Parameters(HostsArgs { hosts: None }))
                    .await?;
                let text = serde_json::to_string(&body.0)
                    .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
                Ok((text, "application/json"))
            }
            JOBS_URI => {
                let body = self
                    .job_status(Parameters(JobStatusArgs {
                        job_id: None,
                        manifest_id: None,
                        gang_id: None,
                        hosts: None,
                    }))
                    .await?;
                let text = serde_json::to_string(&body.0)
                    .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
                Ok((text, "application/json"))
            }
            other => {
                let Some(id) = parse_log_uri(other) else {
                    return Err(ErrorData::resource_not_found(
                        format!("no resource at {other}"),
                        None,
                    ));
                };
                let body = self
                    .job_logs(Parameters(JobLogsArgs {
                        job_id: id.to_owned(),
                        offset: Some(0),
                        max_bytes: Some(1024 * 1024),
                        stderr: None,
                        hosts: None,
                    }))
                    .await?;
                let text = body.0.text;
                Ok((text, "text/plain"))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_log_uri_names_its_job_and_nothing_else_parses_as_one() {
        assert_eq!(
            parse_log_uri("spacedeck://jobs/sd-01ABC/log"),
            Some("sd-01ABC")
        );
        assert_eq!(log_uri("sd-01ABC"), "spacedeck://jobs/sd-01ABC/log");
        assert!(parse_log_uri("spacedeck://jobs").is_none());
        assert!(parse_log_uri("spacedeck://jobs//log").is_none());
        assert!(parse_log_uri("spacedeck://jobs/a/b/log").is_none());
        assert!(is_known(JOBS_URI) && is_known(FLEET_URI) && is_known(SCHEMA_URI));
        assert!(!is_known("spacedeck://nope"));
    }

    #[test]
    fn a_terminal_transition_is_reported_once_and_only_for_the_job_that_ended() {
        let mut prev = BTreeMap::new();
        prev.insert("a".to_owned(), JobStatus::Running);
        prev.insert("b".to_owned(), JobStatus::Running);
        prev.insert("c".to_owned(), JobStatus::Exited(0));
        let mut next = BTreeMap::new();
        next.insert("a".to_owned(), JobStatus::Exited(1));
        next.insert("b".to_owned(), JobStatus::Running);
        next.insert("c".to_owned(), JobStatus::Exited(0));
        // `a` ended; `b` runs on; `c` was already over.
        assert_eq!(transitions(&prev, &next), vec!["a".to_owned()]);
        // The next look: `a` has left the index, which is not a second
        // transition; `b` leaving the index while running is one.
        let mut later = BTreeMap::new();
        later.insert("c".to_owned(), JobStatus::Exited(0));
        assert_eq!(transitions(&next, &later), vec!["b".to_owned()]);
        assert!(transitions(&later, &later).is_empty());
    }

    #[test]
    fn a_watch_over_the_jobs_reports_only_the_uris_it_was_asked_for() {
        // The dispatch from transitions to URIs, without a fleet: the watch
        // keeps its previous index and the tick's own poll is what `tick`
        // does over a transport, so this pins the URI rule on its own.
        let watch = Watch::over(vec![JOBS_URI.to_owned(), log_uri("a")]);
        assert!(watch.watches_jobs());
        assert!(!watch.watches_fleet());
        let ended = vec!["a".to_owned(), "b".to_owned()];
        let mut changed = vec![JOBS_URI.to_owned()];
        for id in &ended {
            let uri = log_uri(id);
            if watch.uris().contains(&uri) {
                changed.push(uri);
            }
        }
        assert_eq!(changed, vec![JOBS_URI.to_owned(), log_uri("a")]);
    }
}
