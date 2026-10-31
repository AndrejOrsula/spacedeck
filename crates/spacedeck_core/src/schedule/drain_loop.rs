//! The drain loop: placement and observation rounds, and the earlier jobs a
//! recovery drain inherits.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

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
    let context = RoundContext {
        client,
        hosts,
        manifest,
        options,
        observer,
        submission_id,
        created_at_ms,
        effective_environment,
    };
    let mut round = RoundState::read(client, hosts, manifest, options).await;
    let error = context
        .place_queued(&mut round, state, admission)
        .await
        .err();
    (round.placed, Some(round.answered), true, error)
}

/// What every launch in one placement round reads and none of them changes.
struct RoundContext<'r, 'c> {
    client: &'r JobClient<'c>,
    hosts: &'r [Host],
    manifest: &'r Manifest,
    options: &'r DrainOptions,
    observer: &'r dyn DrainObserver,
    submission_id: Option<&'r str>,
    created_at_ms: Option<u64>,
    effective_environment: &'r crate::env::CapturedEnvironment,
}

/// One placement round's reading of the fleet, narrowed as the round's
/// launches use the room it found.
struct RoundState<'a> {
    /// Hosts that answered with free slots and pass the policy, each less what
    /// the round has since launched there or found closed or taken.
    room: Vec<Candidate<'a>>,
    /// Hosts that are not the machine their inventory entry pins.
    refused: Vec<placement::IdentityRefusal>,
    /// Hosts out for the whole round, each with its reason.
    exclusions: Vec<Exclusion>,
    /// The clock the round judges weekday reservations on.
    now: jiff::Timestamp,
    /// How many hosts answered the capacity read.
    answered: usize,
    /// How many jobs this round launched.
    placed: usize,
}

/// The queue's head and the host the round chose for it.
struct Chosen<'a> {
    job: &'a PlannedJob,
    host: &'a Host,
    /// The job's member identity in a coordinated run.
    member_id: String,
}

impl<'a> RoundState<'a> {
    /// Reads how much room every host has, and narrows it by the manifest's
    /// placement policy when one is active.
    async fn read(
        client: &JobClient<'_>,
        hosts: &'a [Host],
        manifest: &Manifest,
        options: &DrainOptions,
    ) -> Self {
        let policy = manifest.manifest.policy();
        let sampler = options
            .sampler
            .as_ref()
            .filter(|_| manifest.manifest.prefer.is_some() || policy.is_active());
        if let Some(sampler) = sampler {
            sampler.invalidate();
        }
        // Boxed so the read's large future is not held inline in every drain's.
        let (room, refused) = Box::pin(placement::read_placement_checked(
            client,
            hosts,
            sampler.map(std::convert::AsRef::as_ref),
            &manifest.placement_disk_paths(),
        ))
        .await;
        // A host that is not the machine its entry pins is out whatever the
        // policy says, and says why rather than reading as unreachable.
        let exclusions = refused
            .iter()
            .map(super::placement::IdentityRefusal::exclusion)
            .collect();
        // Weekday reservations are judged on this round's clock, for
        // each job's own expression, whether or not a policy is set.
        let now = options
            .wall_clock
            .map_or_else(jiff::Timestamp::now, |clock| clock());
        let mut round = Self {
            answered: room.len(),
            room,
            refused,
            exclusions,
            now,
            placed: 0,
        };
        if policy.is_active() {
            round.apply_policy(hosts, &policy, options);
        }
        round
    }

    /// Narrows the round by an active placement policy: without a sampler
    /// every host is out, and otherwise a host without a telemetry sample or
    /// whose sample the policy refuses.
    fn apply_policy(
        &mut self,
        hosts: &[Host],
        policy: &crate::manifest::PlacementPolicy,
        options: &DrainOptions,
    ) {
        if options.sampler.is_none() {
            self.exclusions = hosts
                .iter()
                .map(|host| Exclusion {
                    host: host.name.clone(),
                    reason: "no sampler attached".to_owned(),
                })
                .collect();
            self.room.clear();
        } else {
            for host in hosts {
                if !self.room.iter().any(|c| c.host.name == host.name)
                    && !self.refused.iter().any(|r| r.host == host.name)
                {
                    self.exclusions.push(Exclusion {
                        host: host.name.clone(),
                        reason: "no telemetry sample".to_owned(),
                    });
                }
            }
            // Host carries no separate user; probe_user is the resolved login
            // account, including SSH configuration and deployment defaults.
            let (admitted, rejected) = placement::admit(&self.room, policy, |_| None);
            self.room = admitted;
            self.exclusions.extend(rejected);
        }
    }

    /// The round's candidates in `job`'s own `on` set, narrowed to the host a
    /// coordinated run pinned its member to.
    fn in_set(
        &self,
        job: &PlannedJob,
        pinned_host: Option<&str>,
        options: &DrainOptions,
    ) -> Vec<Candidate<'a>> {
        match options.host_sets.get(&job.on) {
            Some(names) => self
                .room
                .iter()
                .filter(|candidate| {
                    names.contains(&candidate.host.name)
                        && pinned_host.is_none_or(|pinned| pinned == candidate.host.name)
                })
                .cloned()
                .collect(),
            None => self
                .room
                .iter()
                .filter(|candidate| pinned_host.is_none_or(|pinned| pinned == candidate.host.name))
                .cloned()
                .collect(),
        }
    }

    /// Records a launch the target accepted: the job leaves the queue, its
    /// host has that much less room for the rest of the round, and the drain
    /// watches it as its own, or as an earlier job when the target already
    /// had it.
    fn launched(
        &mut self,
        state: &mut DrainState<'_>,
        observer: &dyn DrainObserver,
        outcome: JobOutcome,
        origin: crate::jobs::SubmitOrigin,
    ) {
        state.queue.pop_front();
        state.placements += 1;
        self.placed += 1;
        if let Some(slot) = self.room.iter_mut().find(|c| c.host.name == outcome.host) {
            slot.free = slot.free.saturating_sub(outcome.slots);
        }
        if origin == crate::jobs::SubmitOrigin::Created {
            observer.placed(&outcome);
            state.in_flight.insert(outcome.id.clone(), outcome);
        } else {
            state.earlier.insert(
                (outcome.host.clone(), outcome.id.clone()),
                EarlierJob {
                    outcome,
                    liveness_uncertain: false,
                    release: Release::Done,
                },
            );
        }
    }
}

impl<'r> RoundContext<'r, '_> {
    /// Launches queued jobs until the queue, the parallelism cap or the
    /// placement cap runs out, or the queue's head can go nowhere this round.
    ///
    /// Fails, ending the round, when the only host a job could ever use is not
    /// the machine its entry pins, or when the coordinated run fails to admit a
    /// member or to record its acknowledged launch.
    async fn place_queued(
        &self,
        round: &mut RoundState<'r>,
        state: &mut DrainState<'_>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
    ) -> Result<(), JobClientError> {
        // `in_flight` already grows on each placement, so adding `placed` counts
        // every new job twice and halves the effective cap: `max_parallel = 8`
        // placed four. Found by a five-job manifest on a two-slot host placing one.
        while !state.queue.is_empty() && state.capacity_used() < self.options.max_parallel {
            if self
                .options
                .max_placements
                .is_some_and(|cap| state.placements >= cap)
            {
                break;
            }
            let job = state.queue[0];
            let member_id = format!("matrix:{}", job.index);
            let pinned_host = admission
                .as_ref()
                .and_then(|driver| driver.pinned_host(&member_id));
            let (eligible, reserved_out) = self.candidates(round, job, pinned_host.as_deref())?;
            let Some(host) = super::choose(
                job,
                &eligible,
                &mut state.cursor,
                self.manifest.manifest.prefer,
            ) else {
                self.observer.waiting(
                    job.index,
                    no_host_reason(&eligible, &reserved_out, &round.room),
                );
                break;
            };
            let chosen = Chosen {
                job,
                host,
                member_id,
            };
            if self
                .launch(round, state, admission, &chosen)
                .await?
                .is_break()
            {
                break;
            }
        }
        Ok(())
    }

    /// The hosts `job` may launch on this round, and those a weekday
    /// reservation keeps it off now; the observer hears why any host sits out.
    ///
    /// Fails when the only host `job` could ever land on is not the machine its
    /// entry pins.
    fn candidates(
        &self,
        round: &RoundState<'r>,
        job: &PlannedJob,
        pinned_host: Option<&str>,
    ) -> Result<(Vec<Candidate<'r>>, Vec<Exclusion>), JobClientError> {
        // A job that can only ever land on one host, and that host is not the
        // machine its entry pins, would wait forever: refuse it.
        let only = pinned_host
            .map(str::to_owned)
            .or_else(|| sole_host(job, self.options, self.hosts));
        if let Some(refusal) = only
            .as_deref()
            .and_then(|only| round.refused.iter().find(|r| r.host == only))
        {
            return Err(refusal.error());
        }
        // A job's own `on` narrows the candidates before anything else looks at
        // them. Absent an entry the job may go anywhere the manifest's set
        // reaches, which is what every job without an override wants.
        let in_set = round.in_set(job, pinned_host, self.options);
        let (eligible, reserved_out) = split_reserved(in_set, job, round.now);
        if !round.exclusions.is_empty() || !reserved_out.is_empty() {
            let reasons = round
                .exclusions
                .iter()
                .chain(&reserved_out)
                .map(|e| format!("{}: {}", e.host, e.reason))
                .collect::<Vec<_>>()
                .join("\n");
            self.observer.waiting(job.index, &reasons);
        }
        Ok((eligible, reserved_out))
    }

    /// Renders the chosen job for its host and launches it there unless the
    /// host closed or the coordinated run is full; says whether the round goes
    /// on placing.
    async fn launch(
        &self,
        round: &mut RoundState<'r>,
        state: &mut DrainState<'_>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        chosen: &Chosen<'_>,
    ) -> Result<ControlFlow<()>, JobClientError> {
        let job = chosen.job;
        let host_name = chosen.host.name.clone();

        // Minted here rather than inside `submit`, because `{job_id}` and the
        // `{tag}` that falls back to it are resolved *now*. Rendering against a
        // placeholder gave every job in a sweep the same string, so a manifest
        // using the documented idiom for collision-free artifact paths had all
        // of its jobs write to one path and overwrite each other.
        let id = self.job_id(job);
        let rendered = match job.render(self.manifest, id.as_str(), &host_name) {
            Ok(rendered) => rendered,
            Err(error) => {
                // A template failure is permanent for this job, so it leaves
                // the queue instead of being retried every round.
                state.queue.pop_front();
                state.report.unplaced.push((job.index, error.to_string()));
                return Ok(ControlFlow::Continue(()));
            }
        };

        let mut env = rendered.env;
        // The manifest's own values win: a job that sets a variable explicitly
        // meant that value, and a passthrough silently overriding it would be
        // the configuration reaching past the thing it is configuring.
        self.effective_environment.apply_to(&mut env);
        let request = SubmitRequest {
            command: rendered.command,
            cwd: rendered.cwd,
            env,
            tag: rendered.tag,
            manifest_id: Some(self.manifest.manifest.name.clone()),
            // A matrix point is not a gang rank. The drain loop places the
            // cartesian expansion of a manifest; `launch_gang` is what sets
            // these.
            gang_id: None,
            rank: None,
            axes: job.axes.clone(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: false,
            run_id: self.options.run_id.clone(),
            slots: job.slots,
            log_cap_bytes: self.options.log_cap_bytes,
            memory_max_bytes: self.options.memory_max_bytes,
            allow_degraded: self.options.allow_degraded,
            max_tenants: self.options.max_tenants,
            id: Some(id.clone()),
        };
        if let Some(next) = self
            .launch_hold(round, admission, chosen, id.as_str())
            .await?
        {
            return Ok(next);
        }
        self.submit(round, state, admission, chosen, request)
            .await?;
        Ok(ControlFlow::Continue(()))
    }

    /// The ID `job` launches under: stable across a coordinated retry of the
    /// same submission, and freshly minted otherwise.
    fn job_id(&self, job: &PlannedJob) -> JobId {
        match (self.submission_id, self.created_at_ms) {
            (Some(submission_id), Some(created_at_ms)) => crate::token::stable_job_id(
                submission_id,
                &format!("matrix:{}", job.index),
                created_at_ms,
            ),
            _ => crate::job::JobId::mint(),
        }
    }

    /// What keeps the chosen job off its host right now: the host closed since
    /// the round began, or the coordinated run's concurrency cap is full.
    ///
    /// `None` lets the launch go ahead; otherwise it is what the round does
    /// instead. Fails when the coordinated admission does.
    async fn launch_hold(
        &self,
        round: &mut RoundState<'r>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        chosen: &Chosen<'_>,
        job_id: &str,
    ) -> Result<Option<ControlFlow<()>>, JobClientError> {
        let (job, host) = (chosen.job, chosen.host);
        // Judged before the admission, so a host already closed never pins
        // the member, and again once an awaited admission returns.
        if closed_at_launch(host, job, self.options, self.observer, &mut round.room) {
            return Ok(Some(ControlFlow::Continue(())));
        }
        if let Some(driver) = admission.as_deref_mut() {
            match driver.admit(&chosen.member_id, job_id, &host.name).await {
                Ok(true) => {}
                Ok(false) => {
                    self.observer
                        .waiting(job.index, "the coordinated run concurrency cap is full");
                    return Ok(Some(ControlFlow::Break(())));
                }
                Err(error) => return Err(error),
            }
            // The reservation `admit` took stays: a run permit leaves
            // `Reserved` only by a launch or by target-attributed quiescence
            // (`RunRecord::release_member`), and a released one is a
            // no-relaunch tombstone. It pins the queued member to this host,
            // and the launch once the window reopens re-enters it under the
            // same stable job ID.
            if closed_at_launch(host, job, self.options, self.observer, &mut round.room) {
                return Ok(Some(ControlFlow::Continue(())));
            }
        }
        Ok(None)
    }

    /// Submits the chosen job and records what came of it: a launch, a slot
    /// another client won first, or a failure that unplaces the job.
    ///
    /// Fails when the coordinated run cannot record a launch the target
    /// already acknowledged.
    async fn submit(
        &self,
        round: &mut RoundState<'r>,
        state: &mut DrainState<'_>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        chosen: &Chosen<'_>,
        request: SubmitRequest,
    ) -> Result<(), JobClientError> {
        let (job, host) = (chosen.job, chosen.host);
        match self.client.submit_with_origin(host, &request).await {
            Ok((id, origin)) => {
                self.acknowledge(admission, chosen, &id).await?;
                let outcome = JobOutcome {
                    index: job.index,
                    id,
                    host: host.name.clone(),
                    tag: request.tag,
                    status: JobStatus::Launching,
                    slots: job.slots,
                    placed_at_unix_ms: crate::ring::now_unix_ms(),
                };
                round.launched(state, self.observer, outcome, origin);
            }
            Err(JobClientError::NoCapacity { .. }) => {
                // Another client won the slot between the read and the claim.
                // Exactly what the lease exists for: drop this host for the
                // round and try the next one.
                if let Some(slot) = round.room.iter_mut().find(|c| c.host.name == host.name) {
                    slot.free = 0;
                }
            }
            Err(error) => {
                state.queue.pop_front();
                state.report.unplaced.push((job.index, error.to_string()));
            }
        }
        Ok(())
    }

    /// Tells the coordinated run, if any, that the target acknowledged `id`.
    ///
    /// Fails when the run cannot record it, naming the run, member, job and
    /// host when the drain has a run ID.
    async fn acknowledge(
        &self,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        chosen: &Chosen<'_>,
        id: &JobId,
    ) -> Result<(), JobClientError> {
        let host_name = &chosen.host.name;
        if let Some(driver) = admission.as_deref_mut()
            && let Err(error) = driver
                .submitted(&chosen.member_id, id.as_str(), host_name)
                .await
        {
            // A target acknowledgement already exists. Keep its
            // reservation held and stop; the next coordinated retry
            // will reconcile the stable target identity.
            let error = match self.options.run_id.as_ref() {
                Some(run_id) => JobClientError::AcknowledgedRunProgress {
                    run_id: run_id.clone(),
                    member_id: chosen.member_id.clone(),
                    job_id: id.to_string(),
                    host: host_name.clone(),
                    source: Box::new(error),
                },
                None => error,
            };
            return Err(error);
        }
        Ok(())
    }
}

/// The one host `job` could ever land on: the only name in its own `on` set,
/// or, absent an entry for it, the fleet's only host.
fn sole_host(job: &PlannedJob, options: &DrainOptions, hosts: &[Host]) -> Option<String> {
    match options.host_sets.get(&job.on) {
        Some(names) if names.len() == 1 => names.iter().next().cloned(),
        Some(_) => None,
        None => (hosts.len() == 1).then(|| hosts[0].name.clone()),
    }
}

/// Splits `in_set` into the hosts `job` may launch on at `now` and those a
/// weekday reservation keeps it off, each with the reason.
fn split_reserved<'a>(
    in_set: Vec<Candidate<'a>>,
    job: &PlannedJob,
    now: jiff::Timestamp,
) -> (Vec<Candidate<'a>>, Vec<Exclusion>) {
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
    (eligible, reserved_out)
}

/// Why no host could take a job this round, from the hosts `choose` was
/// offered, those reserved out, and the round's room.
fn no_host_reason(
    eligible: &[Candidate<'_>],
    reserved_out: &[Exclusion],
    room: &[Candidate<'_>],
) -> &'static str {
    if eligible.is_empty() && !reserved_out.is_empty() {
        "every host in this job's own `on` set with a free slot is closed or reserved now"
    } else if eligible.is_empty() && !room.is_empty() {
        "no host in this job's own `on` set is reachable"
    } else {
        "no host with a free slot and the required tags"
    }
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
