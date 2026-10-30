//! The drain loop: placement and observation rounds, and the earlier jobs a
//! recovery drain inherits.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{JobClient, JobClientError, SubmitRequest};
use crate::manifest::{Manifest, PlannedJob};

use super::{
    BARREN_ROUNDS_BEFORE_GIVING_UP, Candidate, DrainObserver, DrainOptions, DrainReport,
    DrainState, EarlierJob, Exclusion, IDLE_POLL_INTERVAL, JobOutcome, MatrixAdmission,
    PRIOR_OBSERVATION_ROUNDS_BEFORE_GIVING_UP, Release, Resumption, SILENT_ROUNDS_BEFORE_GIVING_UP,
};
use super::{placement, resume};

pub(super) fn resumption_prior_jobs(
    resumption: &Resumption,
    coordinated_run: Option<&crate::run::RunRecord>,
) -> Vec<EarlierJob> {
    // Keyed once rather than formatted twice per (existing, planned) pair;
    // the first planned job with a key wins, as the scan's `find` did.
    let mut planned_by_axes = BTreeMap::new();
    for job in &resumption.planned {
        planned_by_axes
            .entry(resume::axes_key(&job.axes))
            .or_insert(job);
    }
    let unreleased: std::collections::BTreeSet<&str> = coordinated_run
        .map(|run| {
            run.permits
                .iter()
                .filter(|permit| permit.state != crate::run::RunPermitState::Released)
                .map(|permit| permit.job_id.as_str())
                .collect()
        })
        .unwrap_or_default();
    resumption
        .existing
        .iter()
        .map(|(host, meta, status)| {
            let planned = planned_by_axes.get(&resume::axes_key(&meta.axes)).copied();
            EarlierJob {
                outcome: JobOutcome {
                    index: planned.map_or(usize::MAX, |job| job.index),
                    id: meta.job_id.clone(),
                    host: host.clone(),
                    tag: meta.tag.clone(),
                    status: status.clone(),
                    slots: planned.map_or_else(
                        || u32::try_from(meta.slots.len()).unwrap_or(u32::MAX),
                        |job| job.slots,
                    ),
                    placed_at_unix_ms: meta.job_id.submitted_at_ms().unwrap_or_default(),
                },
                liveness_uncertain: resumption
                    .liveness_errors
                    .contains_key(&(host.clone(), meta.job_id.clone()))
                    || unreleased.contains(meta.job_id.as_str()),
                release: Release::Done,
            }
        })
        .collect()
}

pub(super) fn append_earlier_report(
    report: &mut DrainReport,
    earlier: impl IntoIterator<Item = EarlierJob>,
) {
    let mut earlier = earlier
        .into_iter()
        .map(|job| job.outcome)
        .collect::<Vec<_>>();
    earlier.sort_by_key(|outcome| outcome.index);
    for outcome in earlier {
        if outcome.status.is_terminal() {
            report.finished.push(outcome);
        } else {
            report.running.push(outcome);
        }
    }
}

/// Runs a manifest's queue until it is empty.
///
/// The loop is deliberately simple and re-derived every round: read occupancy
/// from every candidate host, place what fits, poll what is running, repeat.
/// Nothing is cached between rounds except the identity of the jobs already
/// launched, because everything else is a fact about machines that other
/// clients are also using.
///
/// # Errors
///
/// Only for failures that stop the drain entirely — a transport failure on one
/// host makes that host unavailable for the round rather than ending the run.
pub async fn drain(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
) -> Result<DrainReport, JobClientError> {
    super::drain_with_clock(
        client,
        hosts,
        manifest,
        planned,
        options,
        observer,
        &std::time::Instant::now,
    )
    .await
}

/// [`drain`] with an injected monotonic clock.
///
/// Capacity refresh is time based because a round count silently changes when
/// transport latency or the poll interval changes. Keeping the clock at this
/// seam makes the external-release guarantee testable without sleeping for the
/// production interval.
///
/// # Errors
///
/// Returns [`JobClientError`] only when the drain cannot continue after its
/// bounded placement and observation rounds.
pub async fn drain_with_clock(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    clock: &(dyn Fn() -> std::time::Instant + Send + Sync),
) -> Result<DrainReport, JobClientError> {
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    drain_with_clock_and_submission_id(
        client,
        hosts,
        manifest,
        planned,
        options,
        observer,
        None,
        None,
        &effective_environment,
        None,
        Vec::new(),
        hosts,
        false,
        clock,
    )
    .await
}

/// Internal drain entry point carrying the stable submission identity used by
/// matrix point retries. The public clock seam remains unchanged for callers
/// and tests that do not need token reconciliation.
#[allow(
    clippy::too_many_arguments,
    reason = "the internal seam keeps injected clock and retry identity explicit"
)]
#[allow(
    clippy::too_many_lines,
    reason = "the drain loop keeps admission, observation bounds, reporting, and termination decisions in one auditable sequence"
)]
pub(super) async fn drain_with_clock_and_submission_id(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    submission_id: Option<&str>,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
    mut admission: Option<&mut dyn MatrixAdmission>,
    earlier: Vec<EarlierJob>,
    observation_hosts: &[Host],
    report_earlier: bool,
    clock: &(dyn Fn() -> std::time::Instant + Send + Sync),
) -> Result<DrainReport, JobClientError> {
    let earlier = earlier
        .into_iter()
        .map(|job| ((job.outcome.host.clone(), job.outcome.id.clone()), job))
        .collect();
    let mut state = DrainState {
        queue: planned.iter().collect(),
        in_flight: BTreeMap::new(),
        earlier,
        terminal_holds: BTreeMap::new(),
        quiescing: BTreeMap::new(),
        observation_hosts: observation_hosts.to_vec(),
        coordinated_admission: admission.is_some(),
        report_earlier,
        unavailable_observation_rounds: 0,
        cursor: 0,
        placements: 0,
        report: DrainReport::default(),
    };
    // A non-waiting coordinated drain still needs one attributable poll of
    // earlier held permits, including when the queue is empty. Otherwise the
    // non-waiting exit skips the normal poll that would release a terminal
    // member's permit and preserve its tombstone across target pruning.
    if !options.wait_for_completion && admission.is_some() && state.has_earlier_observation_work() {
        let _ = observe_round(client, options, observer, &mut state, &mut admission).await;
    }
    // Two different kinds of stuck, counted separately because they need
    // different answers.
    //
    // `silent` is a fleet that answered nothing at all — every capacity read
    // and every poll failed. Nothing will improve by asking again forever, and
    // the jobs already launched are fine: they are detached, and a client is
    // not required for them to run. The drain returns and reports them.
    //
    // `barren` is a *reachable* fleet where nothing was placed and nothing
    // finished. That is normal while a long job runs, so it only means
    // something when nothing is in flight either.
    let mut silent_rounds = 0u32;
    let mut barren_rounds = 0u32;

    // The first round always asks: nothing has happened yet, so nothing can
    // have made the question pointless. The deadline independently forces a
    // refresh while this drain has queued work and somebody else's lease may
    // have changed.
    let mut worth_asking = true;
    let mut next_capacity_refresh = clock();
    let mut held = false;
    while !state.queue.is_empty()
        || !state.in_flight.is_empty()
        || state.has_earlier_observation_work()
    {
        let window_reason = if manifest.manifest.window.is_some() {
            let now = options
                .wall_clock
                .map_or_else(jiff::Timestamp::now, |clock| clock());
            manifest
                .manifest
                .window
                .as_ref()
                .and_then(|window| match window.contains(now) {
                    Ok(true) => None,
                    Ok(false) => Some(
                        window
                            .verdict(now)
                            .unwrap_or_else(|error| error.to_string()),
                    ),
                    Err(error) => Some(format!("invalid window: {error}")),
                })
        } else {
            None
        };
        let closed = window_reason.is_some();
        if closed
            && !held
            && let Some(reason) = &window_reason
        {
            observer.held(reason);
        }
        held = closed;
        let refresh_due = clock() >= next_capacity_refresh;
        let (placed, placement_contacts, capacity_read, admission_error) = if closed {
            (0, None, false, None)
        } else {
            place_round(
                client,
                hosts,
                manifest,
                options,
                observer,
                &mut state,
                worth_asking || refresh_due,
                submission_id,
                created_at_ms,
                effective_environment,
                &mut admission,
            )
            .await
        };
        if let Some(error) = admission_error {
            return Err(error);
        }
        if capacity_read {
            next_capacity_refresh = clock()
                .checked_add(options.capacity_refresh_interval)
                .unwrap_or_else(clock);
        }

        if state.in_flight.is_empty()
            && state.queue.is_empty()
            && !state.has_earlier_observation_work()
        {
            break;
        }
        if !options.wait_for_completion {
            if let Some(reason) = &window_reason {
                for job in &state.queue {
                    state.report.unplaced.push((job.index, reason.clone()));
                }
            }
            break;
        }

        let (finished, poll_contacts, observation_unavailable) =
            observe_round(client, options, observer, &mut state, &mut admission).await;

        // Ask again next round if something changed: a placement means the
        // fleet had room and may have more, and a finish is the event that
        // frees a slot. The deadline above adds the external-client case.
        worth_asking = capacity_worth_reading(
            placed,
            finished,
            state.in_flight.is_empty() && !state.has_earlier_observation_work(),
        );

        if !state.in_flight.is_empty() || state.has_earlier_observation_work() {
            if observation_unavailable {
                state.unavailable_observation_rounds += 1;
            } else {
                state.unavailable_observation_rounds = 0;
            }
            if state.unavailable_observation_rounds >= PRIOR_OBSERVATION_ROUNDS_BEFORE_GIVING_UP {
                for job in &state.queue {
                    state.report.unplaced.push((
                        job.index,
                        "capacity-holding jobs could not be observed; their manifest parallelism budget remains reserved"
                            .to_owned(),
                    ));
                }
                break;
            }
        } else {
            state.unavailable_observation_rounds = 0;
        }

        if placed == 0
            && !state.queue.is_empty()
            && state.in_flight.is_empty()
            && state.capacity_used() >= options.max_parallel
            && !state.has_earlier_observation_work()
            && state.has_static_capacity_hold()
        {
            for job in &state.queue {
                state.report.unplaced.push((
                    job.index,
                    "a terminal job still holds the manifest max_parallel budget".to_owned(),
                ));
            }
            break;
        }

        // Only a round that actually reached out can testify to reachability.
        // An earlier draft had the skipped branches report `hosts.len()`, which
        // made a round that contacted nobody look like a healthy one — so the
        // guard below never fired and the drain hung anyway.
        let attempted = placement_contacts.is_some() || poll_contacts.is_some();
        let answered = placement_contacts.unwrap_or(0) + poll_contacts.unwrap_or(0);

        if attempted && answered == 0 {
            silent_rounds += 1;
            // Ten consecutive rounds in which no host answered anything. The
            // launched jobs are detached and unaffected; what is over is this
            // client's ability to watch them, and saying so beats spinning.
            // Requiring `in_flight` to be empty here — as an earlier draft did
            // — meant a drain that lost its fleet mid-run never returned at
            // all, because unobservable jobs never leave `in_flight`.
            if silent_rounds >= SILENT_ROUNDS_BEFORE_GIVING_UP {
                for job in &state.queue {
                    state.report.unplaced.push((
                        job.index,
                        "the fleet stopped answering before this could be placed".to_owned(),
                    ));
                }
                break;
            }
        } else {
            silent_rounds = 0;
        }

        if !closed
            && placed == 0
            && finished == 0
            && answered > 0
            && state.in_flight.is_empty()
            && !state.has_earlier_observation_work()
        {
            barren_rounds += 1;
            // A reachable fleet with nothing running and nothing placeable will
            // not improve on its own: no job is going to finish and free a slot.
            if barren_rounds >= BARREN_ROUNDS_BEFORE_GIVING_UP {
                for job in &state.queue {
                    state
                        .report
                        .unplaced
                        .push((job.index, "no host ever had room for it".to_owned()));
                }
                break;
            }
        } else {
            barren_rounds = 0;
        }

        if options
            .max_placements
            .is_some_and(|cap| state.placements >= cap)
            && state.in_flight.is_empty()
        {
            break;
        }
        if closed
            && finished == 0
            && !state.queue.is_empty()
            && state.in_flight.is_empty()
            && !state.has_earlier_observation_work()
        {
            tokio::time::sleep(IDLE_POLL_INTERVAL).await;
        }
    }

    let mut report = state.report;
    report.running = state.in_flight.into_values().collect();
    if state.report_earlier {
        append_earlier_report(&mut report, state.earlier.into_values());
    }
    Ok(report)
}

/// Places as many queued jobs as the fleet and the parallelism cap allow.
///
/// Returns the number placed, how many hosts answered — or `None` when no host
/// was contacted at all — and whether a capacity snapshot was taken. That
/// distinction is what lets the caller tell "the fleet is full" from "the
/// fleet is gone" and maintain the external refresh deadline.
// One line over the limit for the drain's one loop, which reads top to bottom.
#[allow(clippy::too_many_lines)]
#[allow(
    clippy::too_many_arguments,
    reason = "the round seam keeps injected clock, observer, and retry identity explicit"
)]
async fn place_round(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    state: &mut DrainState<'_>,
    worth_asking: bool,
    submission_id: Option<&str>,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
    admission: &mut Option<&mut dyn MatrixAdmission>,
) -> (usize, Option<usize>, bool, Option<JobClientError>) {
    if state.queue.is_empty() || state.capacity_used() >= options.max_parallel {
        // No attempt was made, so this round has nothing to say about whether
        // the fleet is there. `None` is that answer; a number would be a claim.
        return (0, None, false, None);
    }
    if !worth_asking {
        // The previous round placed nothing and nothing finished, so no slot
        // can have been freed by anything this drain did. Asking every host how
        // much room it has would get the same answer it got a second ago — and
        // a twelve-job manifest against a busy fleet asks for hours. A job
        // finishing is what makes the question worth asking again, and the
        // caller passes that in.
        //
        // Deliberately not a claim about reachability either way: this round
        // contacted nobody, so it reports `None` exactly as the branch above
        // does. Another operator freeing a slot is picked up on the next round
        // that has something to say, and `observe_round` still runs, so a drain
        // never stops watching what it launched.
        return (0, None, false, None);
    }
    let policy = manifest.manifest.policy();
    let sampler = options
        .sampler
        .as_ref()
        .filter(|_| manifest.manifest.prefer.is_some() || policy.is_active());
    if let Some(sampler) = sampler {
        sampler.invalidate();
    }
    // Boxed so the read's large future is not held inline in every drain's.
    let (mut room, refused) = Box::pin(placement::read_placement_checked(
        client,
        hosts,
        sampler.map(std::convert::AsRef::as_ref),
        &manifest.placement_disk_paths(),
    ))
    .await;
    let seen = Some(room.len());
    let mut placed = 0usize;
    // A host that is not the machine its entry pins is out whatever the
    // policy says, and says why rather than reading as unreachable.
    let mut exclusions: Vec<Exclusion> = refused
        .iter()
        .map(super::placement::IdentityRefusal::exclusion)
        .collect();
    // Weekday reservations are judged on this round's clock, for
    // each job's own expression, whether or not a policy is set.
    let now = options
        .wall_clock
        .map_or_else(jiff::Timestamp::now, |clock| clock());
    if policy.is_active() {
        if options.sampler.is_none() {
            exclusions = hosts
                .iter()
                .map(|host| Exclusion {
                    host: host.name.clone(),
                    reason: "no sampler attached".to_owned(),
                })
                .collect();
            room.clear();
        } else {
            for host in hosts {
                if !room.iter().any(|c| c.host.name == host.name)
                    && !refused.iter().any(|r| r.host == host.name)
                {
                    exclusions.push(Exclusion {
                        host: host.name.clone(),
                        reason: "no telemetry sample".to_owned(),
                    });
                }
            }
            // Host carries no separate user; probe_user is the resolved login
            // account, including SSH configuration and deployment defaults.
            let (admitted, rejected) = placement::admit(&room, &policy, |_| None);
            room = admitted;
            exclusions.extend(rejected);
        }
    }

    // `in_flight` already grows on each placement, so adding `placed` counts
    // every new job twice and halves the effective cap: `max_parallel = 8`
    // placed four. Found by a five-job manifest on a two-slot host placing one.
    while !state.queue.is_empty() && state.capacity_used() < options.max_parallel {
        if options
            .max_placements
            .is_some_and(|cap| state.placements >= cap)
        {
            break;
        }
        let job = state.queue[0];
        // A job's own `on` narrows the candidates before anything else looks at
        // them. Absent an entry the job may go anywhere the manifest's set
        // reaches, which is what every job without an override wants.
        let member_id = format!("matrix:{}", job.index);
        let pinned_host = admission
            .as_ref()
            .and_then(|driver| driver.pinned_host(&member_id));
        // A job that can only ever land on one host, and that host is not the
        // machine its entry pins, would wait forever: refuse it.
        let only = pinned_host
            .clone()
            .or_else(|| match options.host_sets.get(&job.on) {
                Some(names) if names.len() == 1 => names.iter().next().cloned(),
                Some(_) => None,
                None => (hosts.len() == 1).then(|| hosts[0].name.clone()),
            });
        if let Some(refusal) = only
            .as_deref()
            .and_then(|only| refused.iter().find(|r| r.host == only))
        {
            return (placed, seen, true, Some(refusal.error()));
        }
        let in_set: Vec<Candidate<'_>> = match options.host_sets.get(&job.on) {
            Some(names) => room
                .iter()
                .filter(|candidate| {
                    names.contains(&candidate.host.name)
                        && pinned_host
                            .as_deref()
                            .is_none_or(|pinned| pinned == candidate.host.name)
                })
                .cloned()
                .collect(),
            None => room
                .iter()
                .filter(|candidate| {
                    pinned_host
                        .as_deref()
                        .is_none_or(|pinned| pinned == candidate.host.name)
                })
                .cloned()
                .collect(),
        };
        let mut reserved_out = Vec::new();
        let mut eligible = Vec::with_capacity(in_set.len());
        for candidate in in_set {
            match placement::reservation_reason(candidate.host, &job.on, now) {
                Some(reason) => reserved_out.push(Exclusion {
                    host: candidate.host.name.clone(),
                    reason,
                }),
                None => eligible.push(candidate),
            }
        }
        if !exclusions.is_empty() || !reserved_out.is_empty() {
            let reasons = exclusions
                .iter()
                .chain(&reserved_out)
                .map(|e| format!("{}: {}", e.host, e.reason))
                .collect::<Vec<_>>()
                .join("\n");
            observer.waiting(job.index, &reasons);
        }
        let Some(host) = super::choose(job, &eligible, &mut state.cursor, manifest.manifest.prefer)
        else {
            observer.waiting(
                job.index,
                if eligible.is_empty() && !reserved_out.is_empty() {
                    "every host in this job's own `on` set with a free slot is closed or reserved now"
                } else if eligible.is_empty() && !room.is_empty() {
                    "no host in this job's own `on` set is reachable"
                } else {
                    "no host with a free slot and the required tags"
                },
            );
            break;
        };
        let host_name = host.name.clone();

        // Minted here rather than inside `submit`, because `{job_id}` and the
        // `{tag}` that falls back to it are resolved *now*. Rendering against a
        // placeholder gave every job in a sweep the same string, so a manifest
        // using the documented idiom for collision-free artifact paths had all
        // of its jobs write to one path and overwrite each other.
        let id = match (submission_id, created_at_ms) {
            (Some(submission_id), Some(created_at_ms)) => crate::token::stable_job_id(
                submission_id,
                &format!("matrix:{}", job.index),
                created_at_ms,
            ),
            _ => crate::job::JobId::mint(),
        };
        let rendered = match job.render(manifest, id.as_str(), &host_name) {
            Ok(rendered) => rendered,
            Err(error) => {
                // A template failure is permanent for this job, so it leaves
                // the queue instead of being retried every round.
                state.queue.pop_front();
                state.report.unplaced.push((job.index, error.to_string()));
                continue;
            }
        };

        let mut env = rendered.env;
        // The manifest's own values win: a job that sets a variable explicitly
        // meant that value, and a passthrough silently overriding it would be
        // the configuration reaching past the thing it is configuring.
        effective_environment.apply_to(&mut env);
        let request = SubmitRequest {
            command: rendered.command,
            cwd: rendered.cwd,
            env,
            tag: rendered.tag.clone(),
            manifest_id: Some(manifest.manifest.name.clone()),
            // A matrix point is not a gang rank. The drain loop places the
            // cartesian expansion of a manifest; `launch_gang` is what sets
            // these.
            gang_id: None,
            rank: None,
            axes: job.axes.clone(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: false,
            run_id: options.run_id.clone(),
            slots: job.slots,
            log_cap_bytes: options.log_cap_bytes,
            memory_max_bytes: options.memory_max_bytes,
            allow_degraded: options.allow_degraded,
            max_tenants: options.max_tenants,
            id: Some(id.clone()),
        };
        // Judged before the admission, so a host already closed never pins
        // the member, and again once an awaited admission returns.
        if closed_at_launch(host, job, options, observer, &mut room) {
            continue;
        }
        if let Some(driver) = admission.as_deref_mut() {
            match driver.admit(&member_id, id.as_str(), &host_name).await {
                Ok(true) => {}
                Ok(false) => {
                    observer.waiting(job.index, "the coordinated run concurrency cap is full");
                    break;
                }
                Err(error) => return (placed, seen, true, Some(error)),
            }
            // The reservation `admit` took stays: a run permit leaves
            // `Reserved` only by a launch or by target-attributed quiescence
            // (`RunRecord::release_member`), and a released one is a
            // no-relaunch tombstone. It pins the queued member to this host,
            // and the launch once the window reopens re-enters it under the
            // same stable job ID.
            if closed_at_launch(host, job, options, observer, &mut room) {
                continue;
            }
        }
        match client.submit_with_origin(host, &request).await {
            Ok((id, origin)) => {
                if let Some(driver) = admission.as_deref_mut()
                    && let Err(error) = driver.submitted(&member_id, id.as_str(), &host_name).await
                {
                    // A target acknowledgement already exists. Keep its
                    // reservation held and stop; the next coordinated retry
                    // will reconcile the stable target identity.
                    let error = match options.run_id.as_ref() {
                        Some(run_id) => JobClientError::AcknowledgedRunProgress {
                            run_id: run_id.clone(),
                            member_id: member_id.clone(),
                            job_id: id.to_string(),
                            host: host_name.clone(),
                            source: Box::new(error),
                        },
                        None => error,
                    };
                    return (placed, seen, true, Some(error));
                }
                state.queue.pop_front();
                state.placements += 1;
                placed += 1;
                if let Some(slot) = room.iter_mut().find(|c| c.host.name == host_name) {
                    slot.free = slot.free.saturating_sub(job.slots);
                }
                let outcome = JobOutcome {
                    index: job.index,
                    id: id.clone(),
                    host: host_name.clone(),
                    tag: rendered.tag,
                    status: JobStatus::Launching,
                    slots: job.slots,
                    placed_at_unix_ms: crate::ring::now_unix_ms(),
                };
                if origin == crate::jobs::SubmitOrigin::Created {
                    observer.placed(&outcome);
                    state.in_flight.insert(id, outcome);
                } else {
                    state.earlier.insert(
                        (host_name, id),
                        EarlierJob {
                            outcome,
                            liveness_uncertain: false,
                            release: Release::Done,
                        },
                    );
                }
            }
            Err(JobClientError::NoCapacity { .. }) => {
                // Another client won the slot between the read and the claim.
                // Exactly what the lease exists for: drop this host for the
                // round and try the next one.
                if let Some(slot) = room.iter_mut().find(|c| c.host.name == host_name) {
                    slot.free = 0;
                }
            }
            Err(error) => {
                state.queue.pop_front();
                state.report.unplaced.push((job.index, error.to_string()));
            }
        }
    }
    (placed, seen, true, None)
}

/// Whether `host`'s window or weekday reservation keeps
/// `job` from launching there now, judged on a fresh clock.
///
/// The round's clock was read before its capacity probe, and the launches
/// ahead of this one, and this one's own coordinated admission, awaited
/// target or authority work since. When the host has closed meanwhile, the
/// job waits with the reason and stays queued, and the host counts as full
/// for the rest of the round, so nothing launches there after the closing.
fn closed_at_launch(
    host: &Host,
    job: &PlannedJob,
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    room: &mut [Candidate<'_>],
) -> bool {
    let now = options
        .wall_clock
        .map_or_else(jiff::Timestamp::now, |clock| clock());
    let Some(reason) = placement::reservation_reason(host, &job.on, now) else {
        return false;
    };
    observer.waiting(
        job.index,
        &format!(
            "{}: {reason}; it closed after this round began, so nothing launched there",
            host.name
        ),
    );
    if let Some(slot) = room.iter_mut().find(|c| c.host.name == host.name) {
        slot.free = 0;
    }
    true
}

/// Whether the next round should ask the fleet how much room it has.
///
/// The capacity read is one exec per host and it ran on every round where the
/// queue was non-empty — so a manifest larger than the fleet asked every host
/// how much room it had, once a second, for the length of the longest job, and
/// got the same answer every time. Only two things can change that answer from
/// inside this drain: a placement (the fleet had room, so it may have more) and
/// a finish (the event that frees a slot).
///
/// `in_flight_empty` is the safety rail rather than an optimisation. With
/// nothing running, no finish is coming — only another operator can free a slot
/// — and [`observe_round`] returns without sleeping when there is nothing to
/// observe, so a round that skipped both reads would spin at the speed of the
/// CPU rather than of the fleet.
pub(super) fn capacity_worth_reading(
    placed: usize,
    finished: usize,
    in_flight_empty: bool,
) -> bool {
    placed > 0 || finished > 0 || in_flight_empty
}

/// Polls every host once and harvests whatever reached a terminal state.
#[allow(
    clippy::too_many_lines,
    reason = "one observation round batches hosts before applying owned and earlier-job evidence together"
)]
pub(super) async fn observe_round(
    client: &JobClient<'_>,
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    state: &mut DrainState<'_>,
    admission: &mut Option<&mut dyn MatrixAdmission>,
) -> (usize, Option<usize>, bool) {
    let watch_earlier = state.has_earlier_observation_work();
    if state.in_flight.is_empty() && !watch_earlier {
        // Nothing to watch, so this round says nothing about reachability.
        return (0, None, false);
    }
    tokio::time::sleep(options.poll_interval).await;
    let mut ids_by_host = BTreeMap::<String, std::collections::BTreeSet<JobId>>::new();
    for outcome in state.in_flight.values() {
        ids_by_host
            .entry(outcome.host.clone())
            .or_default()
            .insert(outcome.id.clone());
    }
    if watch_earlier {
        let permits = state.awaits_release();
        for ((host, id), earlier) in &state.earlier {
            if earlier.needs_observation() || (permits && earlier.release.is_watching()) {
                ids_by_host
                    .entry(host.clone())
                    .or_default()
                    .insert(id.clone());
            }
        }
        if permits {
            for (host, id) in state.quiescing.keys() {
                ids_by_host
                    .entry(host.clone())
                    .or_default()
                    .insert(id.clone());
            }
        }
    }

    let mut unavailable = false;
    let mut host_ids = Vec::new();
    for (name, ids) in ids_by_host {
        if let Some(host) = state
            .observation_hosts
            .iter()
            .find(|host| host.name == name)
        {
            host_ids.push((host, ids.into_iter().collect::<Vec<_>>()));
        } else {
            unavailable = true;
        }
    }
    let mut polls = Vec::with_capacity(host_ids.len());
    for (host, ids) in &host_ids {
        polls.push(async { client.poll(host, ids).await });
    }
    let results = crate::fanout::buffered(polls, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut finished = 0usize;
    let mut polled = 0usize;
    for ((host, ids), result) in host_ids.iter().zip(results) {
        let Ok(poll) = result else {
            unavailable = true;
            continue;
        };
        polled += 1;
        let mut seen = std::collections::BTreeSet::new();
        for observation in &poll.jobs {
            if !ids.contains(&observation.id) {
                continue;
            }
            let key = (host.name.clone(), observation.id.clone());
            let own = state.in_flight.contains_key(&observation.id)
                && state
                    .in_flight
                    .get(&observation.id)
                    .is_some_and(|outcome| outcome.host == host.name);
            let prior = state.earlier.contains_key(&key);
            let held = state.quiescing.contains_key(&key);
            if !own && !prior && !held {
                continue;
            }
            seen.insert(observation.id.clone());
            let mut release_failed = false;
            if let Some(driver) = admission.as_deref_mut()
                && let Err(error) = driver
                    .observed(&host.name, &poll.boot_id, observation)
                    .await
            {
                unavailable = true;
                release_failed = true;
                let _ = error;
            }
            // Read after `observed`, which releases the permit on quiescence.
            // The group is not consulted: after `killed` the supervisor
            // releases the slot lease even if a member outlives the kill.
            let release_evidence = (
                observation.liveness_error.is_some()
                    || observation.supervisor_alive
                    || release_failed,
                admission
                    .as_deref()
                    .is_some_and(|driver| driver.holds_permit(observation.id.as_str())),
            );
            if held && let Some(polls) = state.quiescing.get(&key).copied() {
                let (watching, permit) = release_evidence;
                match Release::Watching(polls).next(watching, permit) {
                    Release::Watching(polls) => {
                        state.quiescing.insert(key.clone(), polls);
                    }
                    Release::Held => {
                        state.quiescing.remove(&key);
                        if let Some(done) = state
                            .report
                            .finished
                            .iter()
                            .find(|outcome| outcome.id == observation.id)
                        {
                            state
                                .terminal_holds
                                .insert(observation.id.clone(), done.clone());
                        }
                    }
                    Release::Done => {
                        state.quiescing.remove(&key);
                        finished += 1;
                    }
                }
            }
            if observation.liveness_error.is_some() {
                unavailable = true;
                if prior && let Some(earlier) = state.earlier.get_mut(&key) {
                    let status = observation.reconcile(&poll.boot_id);
                    let update = earlier.update_observation(Some((status, true)), release_evidence);
                    unavailable |= update.unavailable;
                }
                // A diagnostic cannot replace the last attributable status or
                // authorize a finish hook, capacity release, cancellation, or
                // lost-job reclaim, even if reconcile returns terminal raw data.
                continue;
            }
            let status = observation.reconcile(&poll.boot_id);
            if prior && let Some(earlier) = state.earlier.get_mut(&key) {
                let update =
                    earlier.update_observation(Some((status.clone(), false)), release_evidence);
                // A failed reclaim is reported, never fatal and never dropped:
                // the host keeps those slots until a later reclaim succeeds.
                if status == JobStatus::Lost
                    && let Err(error) = client.reclaim_lost(host, &observation.id).await
                {
                    observer.reclaim_failed(&earlier.outcome, &error);
                }
                if update.released {
                    finished += 1;
                }
            }
            if own {
                let done = state.in_flight.get_mut(&observation.id).map(|outcome| {
                    outcome.status = status.clone();
                    outcome.clone()
                });
                if status.is_terminal()
                    && let Some(done) = done
                {
                    state.in_flight.remove(&observation.id);
                    if status == JobStatus::Lost
                        && let Err(error) = client.reclaim_lost(host, &observation.id).await
                    {
                        observer.reclaim_failed(&done, &error);
                    }
                    if status.holds_slots() {
                        state
                            .terminal_holds
                            .insert(observation.id.clone(), done.clone());
                    } else {
                        let (watching, permit) = release_evidence;
                        match Release::Done.next(watching, permit) {
                            Release::Watching(polls) => {
                                state.quiescing.insert(key.clone(), polls);
                            }
                            Release::Held => {
                                state
                                    .terminal_holds
                                    .insert(observation.id.clone(), done.clone());
                            }
                            Release::Done => {}
                        }
                    }
                    observer.finished(&done);
                    state.report.finished.push(done);
                    finished += 1;
                }
            }
        }
        for id in ids {
            if !seen.contains(id) {
                unavailable = true;
            }
        }
    }
    (finished, Some(polled), unavailable)
}
