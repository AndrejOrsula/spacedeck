//! Stored manifests and the jobs that came from them.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::job::{JobId, JobMeta, JobStatus};
use crate::launch;
use crate::launch::PollScope;
use crate::transport::TransportError;

use super::{
    FoundManifest, JobClient, JobClientError, ManifestJob, ManifestJobKey, ManifestJobs,
    ManifestSearch, UnreachableManifestHost, UnreadableJob,
};
use crate::job::JobObservation;
use crate::{fanout, job, token, transport};
use std::slice;
use std::time::Duration;

impl JobClient<'_> {
    /// Stores a manifest's text on the host that owns its record.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn store_manifest(
        &self,
        host: &Host,
        manifest_id: &str,
        toml: &str,
    ) -> Result<(), JobClientError> {
        let bytes = toml.len();
        if bytes > launch::MANIFEST_FRAME_CEILING {
            return Err(JobClientError::ManifestTooLarge {
                bytes,
                ceiling: launch::MANIFEST_FRAME_CEILING,
            });
        }
        let context = self.context(host).await?;
        let decode_flag = context
            .capabilities
            .base64_decode_flag
            .as_deref()
            .filter(|flag| matches!(*flag, "-d" | "-D"))
            .unwrap_or("-d");
        let stdin = launch::manifest_stdin_payload(toml);
        let out = match self
            .exec(
                host,
                &context,
                "manifest store",
                &launch::store_manifest_script(&context.state_root, manifest_id, toml, decode_flag),
                Some(&stdin),
            )
            .await
        {
            Ok(out) => out,
            Err(JobClientError::Transport(TransportError::TimedOut { .. })) => {
                return Err(JobClientError::ManifestStoreIndeterminate {
                    host: host.name.clone(),
                    reason: "the manifest command timed out after it reached the target".to_owned(),
                });
            }
            // The command started, so the store may have happened.
            Err(JobClientError::Transport(error @ TransportError::PostSpawnFailed { .. })) => {
                return Err(JobClientError::ManifestStoreIndeterminate {
                    host: host.name.clone(),
                    reason: error.to_string(),
                });
            }
            Err(JobClientError::RemoteFailed { exit, stderr, .. })
                if exit < 0 || stderr.contains("response exceeded the output ceiling") =>
            {
                return Err(JobClientError::ManifestStoreIndeterminate {
                    host: host.name.clone(),
                    reason: stderr,
                });
            }
            Err(error) => return Err(error),
        };
        // The script exits zero either way, so the answer is in its output. A
        // store that failed and was reported as success is a `resume` that
        // finds nothing later, a long way from the cause.
        let mut stored = false;
        let mut malformed = false;
        for line in out.lines() {
            if line.trim() == "result=stored" && !stored {
                stored = true;
            } else {
                malformed = true;
            }
        }
        if !stored || malformed {
            return Err(JobClientError::ManifestStoreIndeterminate {
                host: host.name.clone(),
                reason: "the target response did not prove that the manifest was stored".to_owned(),
            });
        }
        Ok(())
    }

    /// Reads a stored manifest back, if this host has one.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`], and
    /// [`JobClientError::ManifestReadProtocol`] for a reply that neither says
    /// the manifest is absent nor carries a decodable copy.
    pub async fn read_manifest(
        &self,
        host: &Host,
        manifest_id: &str,
    ) -> Result<Option<String>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "manifest read",
                &launch::read_manifest_script(&context.state_root, manifest_id),
                None,
            )
            .await?;
        launch::parse_stored_manifest(&out).map_err(|message| {
            JobClientError::ManifestReadProtocol {
                host: host.name.clone(),
                message,
            }
        })
    }

    /// Finds a stored manifest anywhere on the fleet.
    ///
    /// Tries the hash-derived home first, then sweeps. The sweep is not
    /// belt-and-braces: a manifest stored when the inventory had a different
    /// host list hashes to a different home, and refusing to look would turn
    /// "resume this" into "no such manifest" for the oldest sweeps.
    ///
    /// # Errors
    ///
    /// Never — an unreachable host is simply not where the manifest was found.
    pub async fn find_manifest(
        &self,
        hosts: &[Host],
        manifest_id: &str,
    ) -> Result<Option<FoundManifest>, JobClientError> {
        let home = token::home(manifest_id, hosts);
        if let Some(home) = home
            && let Ok(Some(text)) = self.read_manifest(home, manifest_id).await
        {
            return Ok(Some(FoundManifest {
                host: home.name.clone(),
                text,
            }));
        }
        for host in hosts {
            if home.is_some_and(|h| h.name == host.name) {
                continue;
            }
            if let Ok(Some(text)) = self.read_manifest(host, manifest_id).await {
                return Ok(Some(FoundManifest {
                    host: host.name.clone(),
                    text,
                }));
            }
        }
        Ok(None)
    }

    /// Finds a stored manifest while proving that every requested host was
    /// readable.
    ///
    /// A watch snapshot cannot treat an unreachable host as an absent member:
    /// the missing host may own a rank. This strict variant also rejects
    /// divergent copies of the same manifest, since their gang plans would
    /// not describe one immutable approval target. Each host's read runs under
    /// `deadline` (zero is unbounded), so a host that stalls after the
    /// handshake is a failed read rather than a snapshot that never returns.
    ///
    /// # Errors
    ///
    /// [`JobClientError`] when any requested host cannot be queried or when
    /// stored copies disagree.
    pub async fn find_manifest_strict(
        &self,
        hosts: &[Host],
        manifest_id: &str,
        deadline: Duration,
    ) -> Result<Option<FoundManifest>, JobClientError> {
        let preferred = token::home(manifest_id, hosts);
        let mut found: Option<FoundManifest> = None;
        if let Some(host) = preferred
            && let Some(text) =
                transport::within(&host.name, deadline, self.read_manifest(host, manifest_id))
                    .await?
        {
            found = Some(FoundManifest {
                host: host.name.clone(),
                text,
            });
        }
        for host in hosts {
            if preferred.is_some_and(|preferred| preferred.name == host.name) {
                continue;
            }
            let read = self.read_manifest(host, manifest_id);
            let Some(text) = transport::within(&host.name, deadline, read).await? else {
                continue;
            };
            if let Some(existing) = &found {
                if existing.text != text {
                    return Err(JobClientError::RemoteFailed {
                        host: host.name.clone(),
                        operation: "manifest consistency".to_owned(),
                        exit: 1,
                        stderr: format!(
                            "manifest {manifest_id:?} differs from the copy on host {:?}",
                            existing.host
                        ),
                    });
                }
            } else {
                found = Some(FoundManifest {
                    host: host.name.clone(),
                    text,
                });
            }
        }
        Ok(found)
    }

    /// Every job on the fleet that came from one manifest.
    ///
    /// Reads the retained job directories rather than the active index, because
    /// resuming has to know what already *finished* as well as what is running.
    ///
    /// # Errors
    ///
    /// Never — an unreachable host contributes nothing rather than failing the
    /// whole query.
    pub async fn jobs_of_manifest(
        &self,
        hosts: &[Host],
        manifest_id: &str,
    ) -> Result<Vec<ManifestJob>, JobClientError> {
        let mut out = Vec::new();
        for host in hosts {
            let Ok(report) = self.poll_scoped(host, &[], PollScope::All).await else {
                continue;
            };
            for observation in &report.jobs {
                let Ok(meta) = self.meta(host, &observation.id).await else {
                    continue;
                };
                if meta.manifest_id.as_deref() == Some(manifest_id) {
                    out.push(ManifestJob {
                        host: host.name.clone(),
                        meta,
                        status: observation.reconcile(&report.boot_id),
                    });
                }
            }
        }
        Ok(out)
    }

    /// Every retained job from one manifest, with no silent host omissions.
    ///
    /// Gang approval uses this instead of [`Self::jobs_of_manifest`]. The
    /// ordinary listing semantics intentionally skip unavailable hosts, while
    /// a gang snapshot must report uncertainty rather than turn an unreachable
    /// rank into a smaller, apparently complete world.
    ///
    /// # Errors
    ///
    /// [`JobClientError`] when a host poll or retained metadata read fails.
    /// Every polled job's record is read, in framed batches: membership is
    /// decided by `meta.json` alone, never by the poll line's label, so a
    /// record whose label disagrees can neither drop a rank nor hide a failure.
    /// Each host's poll and record reads share `deadline` (zero is
    /// unbounded).
    pub async fn jobs_of_manifest_strict(
        &self,
        hosts: &[Host],
        manifest_id: &str,
        deadline: Duration,
    ) -> Result<Vec<ManifestJob>, JobClientError> {
        let mut out = Vec::new();
        for host in hosts {
            let reads = async {
                let report = self.poll_scoped(host, &[], PollScope::All).await?;
                let ids: Vec<JobId> = report
                    .jobs
                    .iter()
                    .map(|observation| observation.id.clone())
                    .collect();
                let mut next = report.jobs.iter();
                self.check_meta_records(host, &ids, |_, meta| {
                    let Some(observation) = next.next() else {
                        return Ok(());
                    };
                    if meta.manifest_id.as_deref() == Some(manifest_id) {
                        out.push(ManifestJob {
                            host: host.name.clone(),
                            meta,
                            status: observation.reconcile(&report.boot_id),
                        });
                    }
                    Ok(())
                })
                .await
            };
            transport::within(&host.name, deadline, reads).await?;
        }
        Ok(out)
    }

    /// Every retained job from one manifest, the hosts that could not be read
    /// completely, and the retained records that could not be read at all.
    ///
    /// Resume uses this instead of [`Self::jobs_of_manifest`]. A
    /// matrix point still running on a host that is rebooting is not a point
    /// left to place, and the lenient read counted it as one — so a resume
    /// launched it again beside itself, which is exactly what
    /// [`crate::schedule::remaining_after`] exists to prevent. Unlike
    /// [`Self::jobs_of_manifest_strict`] it does not stop at the first failure:
    /// a face has to name *every* host it could not read, not the first.
    ///
    /// Only the records that may belong to the manifest are read. The poll
    /// line already carries each job's manifest (written at launch after
    /// `meta.json`), so a job it names as another manifest's is neither read
    /// nor able to fail the answer: one broken record from an unrelated sweep
    /// used to make every resume on its host refuse. A job with no manifest in
    /// its poll line — launched before the file existed, or stopped before it
    /// was written — still has its metadata read.
    ///
    /// A host is unreachable when its poll or a metadata read fails for a
    /// transport-class reason. A record is *unreadable* — reported per job in
    /// [`ManifestJobs::unreadable`], not as an unreachable host — when the host
    /// answered but its `meta.json` does not parse, carries another schema, or
    /// is absent from a directory that is still there. Absence is looked at
    /// twice, because it is not always a broken record:
    ///
    /// - A job whose status file says `lost` and has no `meta.json` is
    ///   skipped. The launch recipe writes `meta.json` before it spawns the
    ///   supervisor, and only the supervisor starts a payload, so a terminal
    ///   record without metadata is a launch that failed before handoff (the
    ///   pre-launch cleanup marks it `lost`): nothing of it ever ran.
    /// - A job still `launching` (or with no status file) and no `meta.json`
    ///   whose start key names another boot than the host's current one is
    ///   skipped: the host rebooted under that launch, so nothing of it can
    ///   be running. The same record from the current boot is not skipped.
    /// - Otherwise the directory is asked about once more. A job in the middle
    ///   of launching reads as "no such job" too, and so does one the
    ///   retention sweep removed between the poll and the read; only a host
    ///   that then does not report the job lets it be skipped. That second
    ///   round trip happens only on the rare path.
    ///
    /// Hosts are read concurrently, bounded by `concurrency`; `jobs` keeps the
    /// order the hosts were given in, and `unreachable` and `unreadable` are
    /// sorted by host name (and then job id).
    pub async fn jobs_of_manifest_counted(
        &self,
        hosts: &[Host],
        manifest_id: &str,
        concurrency: usize,
    ) -> ManifestJobs {
        let mut reads = Vec::with_capacity(hosts.len());
        for host in hosts {
            reads.push(self.jobs_of_manifest_on(host, manifest_id));
        }
        let mut out = ManifestJobs::default();
        for (host, read) in hosts
            .iter()
            .zip(fanout::buffered(reads, concurrency.max(1)).await)
        {
            match read {
                Ok(host_jobs) => {
                    out.jobs.extend(host_jobs.jobs);
                    out.unreadable.extend(host_jobs.unreadable);
                    out.liveness_errors.extend(host_jobs.liveness_errors);
                }
                Err(error) => out.unreachable.push(UnreachableManifestHost {
                    host: host.name.clone(),
                    error,
                }),
            }
        }
        out.unreachable.sort_by(|a, b| a.host.cmp(&b.host));
        out.unreadable
            .sort_by(|a, b| (&a.host, &a.job_id).cmp(&(&b.host, &b.job_id)));
        out
    }

    /// One host's half of [`Self::jobs_of_manifest_counted`]: its retained
    /// jobs from the manifest and the records that could not be read, or the
    /// error that makes the host's answer incomplete.
    async fn jobs_of_manifest_on(
        &self,
        host: &Host,
        manifest_id: &str,
    ) -> Result<ManifestHostJobs, JobClientError> {
        let report = self.poll_scoped(host, &[], PollScope::All).await?;
        let mut out = ManifestHostJobs::default();
        // The poll line carries the name as `poll_label` leaves it, so that is
        // what it is compared with; the raw name is compared with `meta.json`.
        let label = job::poll_label(manifest_id);
        let candidates: Vec<_> = report
            .jobs
            .iter()
            .filter(|observation| may_be_of_manifest(observation, label.as_deref()))
            .collect();
        // One framed read per batch rather than one exec per job: a sweep of
        // hundreds of points was as many round trips per host. Each answer is
        // what the single read would have said, so the arms below decide each
        // record exactly as before.
        let ids: Vec<JobId> = candidates
            .iter()
            .map(|observation| observation.id.clone())
            .collect();
        let reads = self.meta_each(host, &ids).await?;
        for (observation, read) in candidates.into_iter().zip(reads) {
            self.collect_manifest_record(host, manifest_id, &report, observation, read, &mut out)
                .await?;
        }
        Ok(out)
    }

    async fn collect_manifest_record(
        &self,
        host: &Host,
        manifest_id: &str,
        report: &job::PollReport,
        observation: &JobObservation,
        read: Result<JobMeta, JobClientError>,
        out: &mut ManifestHostJobs,
    ) -> Result<(), JobClientError> {
        match read {
            Ok(meta) => {
                Self::push_matching_manifest_job(host, manifest_id, report, observation, meta, out);
                Ok(())
            }
            Err(missing @ JobClientError::NoSuchJob { .. }) => {
                self.handle_missing_manifest_record(host, report, observation, missing, out)
                    .await
            }
            Err(
                broken @ (JobClientError::CorruptMetadata { .. }
                | JobClientError::SchemaMismatch { .. }),
            ) => {
                out.unreadable
                    .push(self.unreadable_job(host, &observation.id, broken).await?);
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn handle_missing_manifest_record(
        &self,
        host: &Host,
        report: &job::PollReport,
        observation: &JobObservation,
        missing: JobClientError,
        out: &mut ManifestHostJobs,
    ) -> Result<(), JobClientError> {
        if observation.status == JobStatus::Lost
            || missing_launch_did_not_survive(observation, report)
        {
            return Ok(());
        }
        // Gone, or not written yet? Only the first is safe to skip.
        let again = self
            .poll_scoped(host, slice::from_ref(&observation.id), PollScope::Active)
            .await?;
        if again.jobs.iter().any(|job| job.id == observation.id) {
            out.unreadable
                .push(self.unreadable_job(host, &observation.id, missing).await?);
        }
        Ok(())
    }

    fn push_matching_manifest_job(
        host: &Host,
        manifest_id: &str,
        report: &job::PollReport,
        observation: &JobObservation,
        meta: JobMeta,
        out: &mut ManifestHostJobs,
    ) {
        if meta.manifest_id.as_deref() != Some(manifest_id) {
            return;
        }
        if let Some(error) = &observation.liveness_error {
            out.liveness_errors.insert(
                ManifestJobKey {
                    host: host.name.clone(),
                    job_id: observation.id.clone(),
                },
                error.clone(),
            );
        }
        out.jobs.push(ManifestJob {
            host: host.name.clone(),
            meta,
            status: observation.reconcile(&report.boot_id),
        });
    }

    /// Names a retained record that could not be read, with the directory an
    /// operator would look at on the host.
    async fn unreadable_job(
        &self,
        host: &Host,
        id: &JobId,
        error: JobClientError,
    ) -> Result<UnreadableJob, JobClientError> {
        // Already resolved by the poll that found the job, so this is a cache
        // read rather than a round trip.
        let context = self.context(host).await?;
        Ok(UnreadableJob {
            host: host.name.clone(),
            job_id: id.clone(),
            path: context.state_root.job_dir(id),
            error,
        })
    }

    /// Finds a stored manifest, or says which hosts could not be searched.
    ///
    /// [`Self::find_manifest`] answers "not found" when the only copy is on a
    /// host that did not answer, and resume turned that into "no stored
    /// manifest" — a `not_stored` refusal for a fleet that was never fully
    /// asked. This variant keeps the same search order (the
    /// hash-derived home first, then every other host) and stops at the first
    /// copy, but an answer of "not found" is only [`ManifestSearch::Missing`]
    /// when every host was read; otherwise it is
    /// [`ManifestSearch::Unanswered`], naming each host with its error, sorted
    /// by host name.
    ///
    /// Unlike [`Self::find_manifest_strict`] divergent copies are not checked:
    /// the first copy found is the answer, as it is for the lenient search.
    pub async fn find_manifest_counted(&self, hosts: &[Host], manifest_id: &str) -> ManifestSearch {
        let home = token::home(manifest_id, hosts);
        let order = home.into_iter().chain(
            hosts
                .iter()
                .filter(|host| home.is_none_or(|h| h.name != host.name)),
        );
        let mut unanswered = Vec::new();
        for host in order {
            match self.read_manifest(host, manifest_id).await {
                Ok(Some(text)) => {
                    return ManifestSearch::Found {
                        host: host.name.clone(),
                        text,
                    };
                }
                Ok(None) => {}
                Err(error) => unanswered.push(UnreachableManifestHost {
                    host: host.name.clone(),
                    error,
                }),
            }
        }
        if unanswered.is_empty() {
            ManifestSearch::Missing
        } else {
            unanswered.sort_by(|a, b| a.host.cmp(&b.host));
            ManifestSearch::Unanswered(unanswered)
        }
    }
}

/// Whether a polled job may come from the manifest whose poll label is
/// `label`.
///
/// A job whose own poll line names another manifest is not the caller's
/// business and not worth a metadata read. A label equal to this one may
/// still be another manifest (`"sweep "` and `"sweep"` share one), and a job
/// with no label predates the field or stopped before writing it; the
/// metadata read settles both.
fn may_be_of_manifest(observation: &JobObservation, label: Option<&str>) -> bool {
    observation
        .manifest
        .as_deref()
        .is_none_or(|manifest| Some(manifest) == label)
}

/// Whether a missing record belongs to a launch that could not have survived.
fn missing_launch_did_not_survive(observation: &JobObservation, report: &job::PollReport) -> bool {
    // A launch the host rebooted under: still `launching` (or with no status
    // file, which the poll reports as `launching`), with a start key from
    // another boot. A live process group outweighs the boot rule: that is live
    // evidence the boot id was misread or rewritten, not a point safe to place
    // again beside itself.
    observation.status == JobStatus::Launching
        && !observation.group_alive
        && observation.start_key.as_ref().is_some_and(|key| {
            job::valid_boot_id(&report.boot_id)
                && job::valid_boot_id(&key.boot_id)
                && key.boot_id != report.boot_id
        })
}

/// One host's contribution to [`ManifestJobs`].
#[derive(Debug, Default)]
struct ManifestHostJobs {
    /// Matched jobs on this host.
    jobs: Vec<ManifestJob>,
    /// Retained jobs on this host whose metadata could not be read.
    unreadable: Vec<UnreadableJob>,
    /// Liveness diagnostics for matched jobs on this host.
    liveness_errors: BTreeMap<ManifestJobKey, String>,
}
