//! Cancellation: the controller cancel script and selector resolution.

use std::fmt::Write as _;

use crate::inventory::Host;
use crate::job::{JobId, JobMeta, JobObservation, PollReport, StateRoot};

use super::{
    CancelOutcome, CancelResolution, CancelSelector, CancelTarget, ExistingJobState, HostContext,
    JobClient, JobClientError, UnreachableCancelHost, submit,
};
use crate::launch::PollScope;
use crate::ops::ReadBounds;
use crate::{fanout, job, render, transport, workflow};
use futures::stream;
use std::slice;

impl JobClient<'_> {
    /// Cancels one job.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] or [`JobClientError::LaunchIndeterminate`]
    /// when the target cannot establish that an owner process group is absent.
    pub async fn cancel(
        &self,
        host: &Host,
        id: &JobId,
        grace_secs: u32,
    ) -> Result<CancelOutcome, JobClientError> {
        let context = self.context(host).await?;
        let metadata = self.cancel_metadata(host, &context, id).await?;
        if let Some(metadata) = metadata
            && let Some(workflow) = metadata.workflow
        {
            let response = workflow::fence(self.transport, host, &workflow)
                .await
                .map_err(|error| JobClientError::WorkflowFenceFailed {
                    host: host.name.clone(),
                    reason: error.to_string(),
                })?;
            submit::workflow_fence_confirmed(&response).map_err(|reason| {
                JobClientError::WorkflowFenceFailed {
                    host: host.name.clone(),
                    reason,
                }
            })?;
        }
        let out = self
            .exec(
                host,
                &context,
                "cancel",
                &controller_cancel_script(&context.state_root, id, grace_secs),
                None,
            )
            .await?;
        Ok(CancelOutcome::parse(&out))
    }

    /// Reads metadata before cancellation, checking the directory if metadata is absent.
    async fn cancel_metadata(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
    ) -> Result<Option<JobMeta>, JobClientError> {
        Ok(match self.meta(host, id).await {
            Ok(metadata) => Some(metadata),
            // The regular controller preserves the existing answer for a job
            // whose directory is already gone. If the directory remains but
            // its metadata cannot be read, do not guess that it is ordinary:
            // an attributed workflow job must never reach numeric fallback.
            Err(JobClientError::NoSuchJob { .. }) => {
                self.confirm_missing_cancel_metadata(host, context, id)
                    .await?
            }
            Err(error) => return Err(error),
        })
    }

    /// Permits ordinary cancellation without metadata only for an absent job directory.
    async fn confirm_missing_cancel_metadata(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
    ) -> Result<Option<JobMeta>, JobClientError> {
        match self.existing_job_state(host, context, id).await {
            Ok(ExistingJobState::Absent) => Ok(None),
            Ok(ExistingJobState::Present) => Err(JobClientError::WorkflowFenceFailed {
                host: host.name.clone(),
                reason: "job metadata is unavailable while its directory remains".to_owned(),
            }),
            Ok(ExistingJobState::Indeterminate { reason }) => {
                Err(JobClientError::WorkflowFenceFailed {
                    host: host.name.clone(),
                    reason: format!(
                        "job metadata is unavailable and directory ownership is uncertain: {reason}"
                    ),
                })
            }
            Err(error) => Err(error),
        }
    }
}

/// A controller request that never carries a recorded or externally supplied
/// process-group number. The launch-owned controller resolves its own current
/// group at signal delivery.
pub(super) fn controller_cancel_script(
    state_root: &StateRoot,
    id: &JobId,
    grace_secs: u32,
) -> String {
    let mut s = String::new();
    let grace = grace_secs.min(3600);
    controller_cancel_preamble(&mut s, state_root, id);
    controller_cancel_publish(&mut s, grace);
    controller_cancel_wait(&mut s, grace);
    s
}

fn controller_cancel_preamble(s: &mut String, state_root: &StateRoot, id: &JobId) {
    let dir = state_root.job_dir(id);
    let active = state_root.active_entry(id);
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_D={}", render::sh_quote(&dir));
    let _ = writeln!(s, "SD_JOB={}", render::sh_quote(id.as_str()));
    let _ = writeln!(s, "SD_READY=\"$SD_D/controller_ready\"");
    let _ = writeln!(s, "SD_CONTROL=\"$SD_D/control\"");
    let _ = writeln!(s, "SD_ACK=\"$SD_D/control_ack\"");
    let _ = writeln!(s, "SD_STATE=\"$SD_D/controller_state\"");
    let _ = writeln!(s, "SD_DONE=\"$SD_D/payload_done\"");
    let _ = writeln!(s, "SD_ACTIVE={}", render::sh_quote(&active));
    let _ = writeln!(
        s,
        "[ -L \"$SD_D\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "[ -d \"$SD_D\" ] || {{ printf 'result=no_such_job\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "[ -L \"$SD_D/lifecycle_version\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "[ -e \"$SD_D/lifecycle_version\" ] && [ ! -f \"$SD_D/lifecycle_version\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "SD_LV=$(cat \"$SD_D/lifecycle_version\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_LV\" = {} ] || {{ printf 'result=indeterminate\\n'; exit 0; }}",
        render::sh_quote(job::LIFECYCLE_PROTOCOL)
    );
    controller_cancel_boot_guard(s);
    let _ = writeln!(
        s,
        "[ -f \"$SD_READY\" ] && [ ! -L \"$SD_READY\" ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "[ \"$(cat \"$SD_READY\" 2>/dev/null || echo '')\" = ready ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "for SD_MARK in \"$SD_ACK\" \"$SD_STATE\" \"$SD_DONE\" \"$SD_CONTROL\"; do [ -L \"$SD_MARK\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }}; [ -e \"$SD_MARK\" ] && [ ! -f \"$SD_MARK\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }}; done"
    );
    let _ = writeln!(
        s,
        "[ -L \"$SD_D/status\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "[ -e \"$SD_D/status\" ] && [ ! -f \"$SD_D/status\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    // A supervisor may have published a terminal status just before its
    // controller-state marker reaches `drained`. Terminal status is the
    // authoritative answer and cancellation must not turn it back into
    // `killing` merely because the retained directory is still readable.
    let _ = writeln!(
        s,
        "SD_STATUS=$(cat \"$SD_D/status\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "case \"$SD_STATUS\" in exited:*|killed|unkillable|lost) printf 'result=already_gone\\n'; exit 0 ;; esac"
    );
    let _ = writeln!(
        s,
        "[ -L \"$SD_CONTROL\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "if [ -f \"$SD_DONE\" ] && [ \"$(cat \"$SD_STATE\" 2>/dev/null || echo '')\" = drained ]; then printf 'result=already_gone\\n'; exit 0; fi"
    );
}

/// Refuses damaged or stale boot identity before any control mailbox mutation.
fn controller_cancel_boot_guard(s: &mut String) {
    // Controller ownership prevents numeric-PGID reuse, but it does not waive
    // the recorded boot guard, even when a live controller still answers.
    let _ = writeln!(
        s,
        "[ -f \"$SD_D/start_key\" ] && [ ! -L \"$SD_D/start_key\" ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    // Count raw bounded input before shell substitution can strip newlines or
    // NUL bytes. Both reads are capped even if the record changes between them.
    let _ = writeln!(
        s,
        "SD_KEY_BYTES=$(dd if=\"$SD_D/start_key\" bs=257 count=1 2>/dev/null | wc -c)"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_KEY_BYTES\" -le 256 ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "SD_KEY=$(dd if=\"$SD_D/start_key\" bs=256 count=1 2>/dev/null) || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "SD_WAS=${{SD_KEY%% *}}");
    let _ = writeln!(
        s,
        "[ -n \"$SD_WAS\" ] && [ \"$SD_WAS\" != \"$SD_KEY\" ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "SD_NOW=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo unknown)"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_WAS\" = \"$SD_NOW\" ] || {{ printf 'result=stale_boot\\n'; exit 0; }}"
    );
}

fn controller_cancel_publish(s: &mut String, grace: u32) {
    let _ = writeln!(s, "rm -f \"$SD_ACK\" 2>/dev/null || :");
    let _ = writeln!(s, "SD_REQ=$$");
    // The supervisor is the sole terminal-status writer. A client-side
    // `status -> killing` read/rename can race the supervisor's terminal
    // publication; if the client then disconnects, the retained record can be
    // pinned at `killing` forever. The controller records accepted cancellation
    // in `controller_state`, and the supervisor derives the terminal result
    // from that marker after the payload group drains.

    let _ = writeln!(s, "SD_TMP=\"$SD_CONTROL.tmp.$$\"");
    let _ = writeln!(
        s,
        "(set -C; printf 'SPACDECK_CONTROL_V2\\nnonce=%s\\nrequest=%s\\nop=cancel\\ngrace={grace}\\n' \"$SD_JOB\" \"$SD_REQ\" >\"$SD_TMP\") 2>/dev/null || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "chmod 600 \"$SD_TMP\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "mv \"$SD_TMP\" \"$SD_CONTROL\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; printf 'result=indeterminate\\n'; exit 0; }}"
    );
}

fn controller_cancel_wait(s: &mut String, grace: u32) {
    let wait_secs = grace.saturating_add(15).min(3615);
    let _ = writeln!(s, "SD_RESULT=indeterminate");
    let _ = writeln!(s, "SD_I=0");
    let _ = writeln!(s, "while [ \"$SD_I\" -lt {wait_secs} ]; do");
    let _ = writeln!(s, "  SD_REPLY=$(cat \"$SD_ACK\" 2>/dev/null || echo '')");
    let _ = writeln!(s, "  case \"$SD_REPLY\" in");
    let _ = writeln!(
        s,
        "    \"SPACDECK_CONTROL_V2 request=$SD_REQ nonce=$SD_JOB result=terminated\") SD_RESULT=terminated; break ;;"
    );
    let _ = writeln!(
        s,
        "    \"SPACDECK_CONTROL_V2 request=$SD_REQ nonce=$SD_JOB result=already_done\") SD_RESULT=already_gone; break ;;"
    );
    let _ = writeln!(
        s,
        "    \"SPACDECK_CONTROL_V2 request=$SD_REQ nonce=$SD_JOB result=rejected\") SD_RESULT=indeterminate; break ;;"
    );
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "  SD_CS=$(cat \"$SD_STATE\" 2>/dev/null || echo '')");
    let _ = writeln!(
        s,
        "  case \"$SD_CS\" in killed) SD_RESULT=killed; break ;; unkillable) SD_RESULT=unkillable; break ;; drained) SD_RESULT=already_gone; break ;; controlblocked) SD_RESULT=indeterminate; break ;; esac"
    );
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "  SD_I=$((SD_I + 1))");
    let _ = writeln!(s, "done");
    // `active/$SD_JOB` is removed only after the supervisor has published its
    // terminal status and released the leases. Waiting for that removal keeps
    // cancellation's answer behind the supervisor's terminal publication.
    let _ = writeln!(s, "SD_FINAL_I=0");
    let _ = writeln!(s, "while [ \"$SD_FINAL_I\" -lt {wait_secs} ]; do");
    let _ = writeln!(s, "  if [ -L \"$SD_ACTIVE\" ]; then break; fi");
    let _ = writeln!(s, "  if [ ! -e \"$SD_ACTIVE\" ]; then");
    let _ = writeln!(s, "    if [ \"$SD_RESULT\" = indeterminate ]; then");
    let _ = writeln!(
        s,
        "      SD_FINAL_STATUS=$(cat \"$SD_D/status\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "      case \"$SD_FINAL_STATUS\" in");
    let _ = writeln!(
        s,
        "        exited:*|killed|unkillable|lost) SD_RESULT=already_gone ;;"
    );
    let _ = writeln!(s, "      esac");
    let _ = writeln!(s, "    fi");
    let _ = writeln!(s, "    break");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "  SD_FINAL_I=$((SD_FINAL_I + 1))");
    let _ = writeln!(s, "done");
    // No status repair follows the fence. The launch-owned supervisor has
    // already written the authoritative terminal result before removing this
    // index entry; a cancellation client must not become a second writer.
    let _ = writeln!(s, "printf 'result=%s\\n' \"$SD_RESULT\"");
}

/// The jobs a selector names, in a stable order, and the hosts that could not
/// be asked.
///
/// A host that cannot be reached contributes no target, but it is never
/// silent: it comes back in [`CancelResolution::unreachable`] with the error
/// its poll failed with. A cancel over a fleet with one machine down should
/// still stop what it can reach, and must also say that it could not see the
/// rest — a face turns an empty resolution with an unreachable host into
/// `unreachable`, never `not_found`.
///
/// The polls are fanned out `bounds.concurrency` at a time, as
/// [`crate::listing::list_jobs`] does: a fleet with several hosts switched off
/// used to pay their connect timeouts one after another. Each poll is a read
/// and runs under `bounds.deadline`, so a host that stalls after the handshake
/// is one unreachable host rather than a cancel that never starts.
///
/// A single job id is located rather than scanned for: the polls are consumed
/// as they answer, and the first host that reports the job is the answer — the
/// polls still in flight are dropped and the unreachable list is empty, since a
/// host that did not answer cannot hold a second copy of an id already found.
/// Otherwise every host whose poll failed is listed. Waiting for a switched-off
/// host's connect timeout after the job had been found made a cancel by id pay
/// for machines it did not need.
///
/// Terminal jobs are dropped for every selector *except* a single job id: that
/// one names a specific job, and the caller asked about it deserves its real
/// answer rather than "nothing to cancel".
pub async fn resolve_cancel<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    selector: &CancelSelector,
    bounds: ReadBounds,
) -> CancelResolution<'h> {
    if let CancelSelector::Job(id) = selector {
        return locate_job(client, hosts, id, bounds).await;
    }
    let reports = poll_cancel_hosts(client, hosts, bounds).await;
    let selector_label = cancel_selector_label(selector);
    let mut resolution =
        collect_cancel_targets(hosts, reports, selector, selector_label.as_deref());
    sort_cancel_resolution(&mut resolution);
    resolution
}

async fn poll_cancel_hosts(
    client: &JobClient<'_>,
    hosts: &[Host],
    bounds: ReadBounds,
) -> Vec<Result<PollReport, JobClientError>> {
    // Built in a loop rather than by `map`, for the higher-ranked-bound reason
    // `list_jobs` gives. `buffered` keeps the host order.
    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(transport::within(
            &host.name,
            bounds.deadline,
            client.poll_scoped(host, &[], PollScope::Active),
        ));
    }
    fanout::buffered(polls, bounds.concurrency).await
}

fn cancel_selector_label(selector: &CancelSelector) -> Option<String> {
    match selector {
        CancelSelector::Manifest(name) | CancelSelector::Gang(name) => job::poll_label(name),
        CancelSelector::Job(_) | CancelSelector::AllMine => None,
    }
}

fn collect_cancel_targets<'h>(
    hosts: &'h [Host],
    reports: Vec<Result<PollReport, JobClientError>>,
    selector: &CancelSelector,
    selector_label: Option<&str>,
) -> CancelResolution<'h> {
    let mut targets: Vec<CancelTarget<'h>> = Vec::new();
    let mut unreachable: Vec<UnreachableCancelHost<'h>> = Vec::new();
    for (host, report) in hosts.iter().zip(reports) {
        let report = match report {
            Ok(report) => report,
            Err(error) => {
                unreachable.push(UnreachableCancelHost { host, error });
                continue;
            }
        };
        for observation in &report.jobs {
            if observation.reconcile(&report.boot_id).is_terminal() {
                continue;
            }
            if cancel_selector_matches(selector, selector_label, observation) {
                targets.push(CancelTarget {
                    host,
                    job_id: observation.id.clone(),
                });
            }
        }
    }
    CancelResolution {
        targets,
        unreachable,
    }
}

fn cancel_selector_matches(
    selector: &CancelSelector,
    selector_label: Option<&str>,
    observation: &JobObservation,
) -> bool {
    match selector {
        // Every job under this state root is this operator's, because the
        // state root is their own `$HOME` on each host. There is no filter to
        // apply; another operator's jobs are not reachable from here at all.
        CancelSelector::AllMine => true,
        CancelSelector::Manifest(_) => {
            poll_label_matches(observation.manifest.as_deref(), selector_label)
        }
        // A gang matches on its own id, falling back to the manifest name it
        // launched under: a rank from before gangs recorded a gang id has only
        // the second.
        CancelSelector::Gang(_) => {
            poll_label_matches(observation.gang.as_deref(), selector_label)
                || poll_label_matches(observation.manifest.as_deref(), selector_label)
        }
        // Handled by `locate_job`: a single id is located rather than matched.
        CancelSelector::Job(_) => false,
    }
}

fn sort_cancel_resolution(resolution: &mut CancelResolution<'_>) {
    // Sorted, so two runs against an unchanged fleet cancel in the same order
    // and print the same list.
    resolution
        .targets
        .sort_by(|a, b| (&a.host.name, &a.job_id).cmp(&(&b.host.name, &b.job_id)));
    resolution
        .unreachable
        .sort_by(|a, b| a.host.name.cmp(&b.host.name));
}

/// Compares a caller's raw label with the normalized value carried by a poll.
/// An empty normalized label never matches an absent poll field: an empty
/// selector has always named no manifest or gang.
fn poll_label_matches(observed: Option<&str>, requested: Option<&str>) -> bool {
    requested.is_some_and(|requested| observed == Some(requested))
}

/// [`resolve_cancel`] for a single job id: the first host that reports it, or
/// every host that could not be asked.
async fn locate_job<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    id: &JobId,
    bounds: ReadBounds,
) -> CancelResolution<'h> {
    use futures::stream::StreamExt as _;

    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(async move {
            let poll = client.poll(host, slice::from_ref(id));
            (
                host,
                transport::within(&host.name, bounds.deadline, poll).await,
            )
        });
    }
    // Unordered, so a found job is not held behind a slower host earlier in
    // the list; the stream is dropped on the first match, which drops the
    // polls still in flight.
    let mut answers = stream::iter(polls).buffer_unordered(bounds.concurrency.max(1));
    let mut unreachable: Vec<UnreachableCancelHost<'h>> = Vec::new();
    while let Some((host, report)) = answers.next().await {
        match report {
            // A job id one host reported is the whole answer. A host that did
            // not answer cannot hold a second copy of it, so listing one would
            // make a complete cancel look partial.
            Ok(report) if report.jobs.iter().any(|j| j.id == *id) => {
                return CancelResolution {
                    targets: vec![CancelTarget {
                        host,
                        job_id: id.clone(),
                    }],
                    unreachable: Vec::new(),
                };
            }
            Ok(_) => {}
            Err(error) => unreachable.push(UnreachableCancelHost { host, error }),
        }
    }
    unreachable.sort_by(|a, b| a.host.name.cmp(&b.host.name));
    CancelResolution {
        targets: Vec::new(),
        unreachable,
    }
}
