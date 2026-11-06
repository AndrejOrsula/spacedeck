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
    let mut drain = DrainLoop {
        launch: RoundContext {
            client,
            hosts,
            manifest,
            options,
            observer,
            submission_id,
            created_at_ms,
            effective_environment,
        },
        clock,
        silent_rounds: 0,
        barren_rounds: 0,
        occupied_since: None,
        // The first round always asks: nothing has happened yet, so nothing
        // can have made the question pointless. The deadline independently
        // forces a refresh while this drain has queued work and somebody
        // else's lease may have changed.
        worth_asking: true,
        next_capacity_refresh: clock(),
        held: false,
    };
    while has_work(&state) {
        if drain.round(&mut state, &mut admission).await?.is_break() {
            break;
        }
    }
    Ok(final_report(state))
}

/// What the drain loop carries from one round to the next beside its
/// [`DrainState`].
///
/// Three different kinds of stuck are counted separately because they need
/// different answers. `silent` is a fleet that answered nothing at all —
/// every capacity read and every poll failed. Nothing will improve by asking
/// again forever, and the jobs already launched are fine: they are detached,
/// and a client is not required for them to run. The drain returns and
/// reports them. `barren` is a *reachable, unsuitable* fleet where nothing
/// was placed and nothing finished. That is normal while a long job runs, so
/// it only means something when nothing is in flight either. `occupied` is a
/// reachable eligible host that may become usable when another client frees
/// its slots.
struct DrainLoop<'r, 'c> {
    /// What every placement round reads and none of them changes.
    launch: RoundContext<'r, 'c>,
    /// The injected monotonic clock the capacity refresh deadline runs on.
    clock: &'r (dyn Fn() -> std::time::Instant + Send + Sync),
    /// Consecutive rounds that reached out and heard nothing.
    silent_rounds: u32,
    /// Consecutive open rounds in which a reachable fleet placed and finished
    /// nothing while nothing was in flight.
    barren_rounds: u32,
    /// When a reachable eligible host was first found occupied by unrelated
    /// work, measured by the injected monotonic clock.
    occupied_since: Option<std::time::Instant>,
    /// Whether the last round changed what the fleet's room may be (see
    /// [`capacity_worth_reading`]).
    worth_asking: bool,
    /// When the next capacity read is due whatever the last round changed.
    next_capacity_refresh: std::time::Instant,
    /// Whether the manifest's window held the queue last round, so the
    /// observer hears each closing once.
    held: bool,
}

/// One placement round's answer.
struct Placement {
    /// How many jobs it launched.
    placed: usize,
    /// How many hosts answered its capacity read, or `None` when it
    /// contacted nobody.
    contacts: Option<usize>,
    /// A reachable candidate satisfies queued job policy but lacks slots.
    occupied: bool,
}

/// What one round did and heard, as the drain's give-up bounds read it.
struct RoundEvidence {
    /// Whether the manifest's window held the queue.
    closed: bool,
    /// How many jobs the round launched.
    placed: usize,
    /// How many watched jobs finished or released what they held.
    finished: usize,
    /// Whether the round reached out to any host at all.
    attempted: bool,
    /// How many hosts answered its capacity read and its polls together.
    answered: usize,
    /// Whether a watched job went without an attributable answer.
    observation_unavailable: bool,
    /// Number of otherwise-eligible hosts that had too few free slots.
    occupied_hosts: usize,
}

impl DrainLoop<'_, '_> {
    /// Runs one placement and observation round, and says whether the drain
    /// ends after it.
    async fn round(
        &mut self,
        state: &mut DrainState<'_>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
    ) -> Result<ControlFlow<()>, JobClientError> {
        let window_reason = self.window_reason();
        let closed = window_reason.is_some();
        self.note_hold(window_reason.as_deref());
        let placement = self.place(state, admission, closed).await?;
        if ends_before_observing(
            state,
            self.launch.options.wait_for_completion,
            window_reason.as_deref(),
        ) {
            return Ok(ControlFlow::Break(()));
        }
        let launch = &self.launch;
        let (finished, poll_contacts, observation_unavailable) = observe_round(
            launch.client,
            launch.options,
            launch.observer,
            state,
            admission,
        )
        .await;
        // Ask again next round if something changed: a placement means the
        // fleet had room and may have more, and a finish is the event that
        // frees a slot. The deadline in `place` adds the external-client case.
        self.worth_asking =
            capacity_worth_reading(placement.placed, finished, nothing_to_watch(state));
        // Only a round that actually reached out can testify to reachability.
        // An earlier draft had the skipped branches report `hosts.len()`, which
        // made a round that contacted nobody look like a healthy one — so the
        // silent bound never fired and the drain hung anyway.
        let evidence = RoundEvidence {
            closed,
            placed: placement.placed,
            finished,
            attempted: placement.contacts.is_some() || poll_contacts.is_some(),
            answered: placement.contacts.unwrap_or(0) + poll_contacts.unwrap_or(0),
            observation_unavailable,
            occupied_hosts: usize::from(
                placement.occupied && self.launch.options.occupied_wait.is_some(),
            ),
        };
        if let Some(reason) = self.give_up_reason(state, &evidence) {
            unplace_queue(state, reason);
            return Ok(ControlFlow::Break(()));
        }
        if placement_cap_spent(self.launch.options, state) {
            return Ok(ControlFlow::Break(()));
        }
        if idles_until_open(state, &evidence) {
            tokio::time::sleep(IDLE_POLL_INTERVAL).await;
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Why the manifest's window keeps its queue from placing now: the
    /// window's verdict while it is closed, or why it cannot be judged.
    /// `None` while it is open or when the manifest has none, in which case
    /// the wall clock is not read.
    fn window_reason(&self) -> Option<String> {
        let window = self.launch.manifest.manifest.window.as_ref()?;
        let now = self
            .launch
            .options
            .wall_clock
            .map_or_else(jiff::Timestamp::now, |clock| clock());
        match window.contains(now) {
            Ok(true) => None,
            Ok(false) => Some(
                window
                    .verdict(now)
                    .unwrap_or_else(|error| error.to_string()),
            ),
            Err(error) => Some(format!("invalid window: {error}")),
        }
    }

    /// Tells the observer why the queue is held, once each time the window
    /// closes.
    fn note_hold(&mut self, window_reason: Option<&str>) {
        if let Some(reason) = window_reason
            && !self.held
        {
            self.launch.observer.held(reason);
        }
        self.held = window_reason.is_some();
    }

    /// Places what fits unless the window is closed, and moves the capacity
    /// refresh deadline on whenever the round read the fleet's room.
    ///
    /// Fails when the coordinated run refuses or cannot record an admission,
    /// or when the only host a job could use is not the machine its entry
    /// pins.
    async fn place(
        &mut self,
        state: &mut DrainState<'_>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        closed: bool,
    ) -> Result<Placement, JobClientError> {
        let refresh_due = (self.clock)() >= self.next_capacity_refresh;
        if closed {
            return Ok(Placement {
                placed: 0,
                contacts: None,
                occupied: false,
            });
        }
        let (placed, contacts, capacity_read, occupied, admission_error) = place_round(
            &self.launch,
            state,
            self.worth_asking || refresh_due,
            admission,
        )
        .await;
        if let Some(error) = admission_error {
            return Err(error);
        }
        if capacity_read {
            self.next_capacity_refresh = (self.clock)()
                .checked_add(self.launch.options.capacity_refresh_interval)
                .unwrap_or_else(self.clock);
        }
        Ok(Placement {
            placed,
            contacts,
            occupied,
        })
    }

    /// Why the drain stops waiting for its queue, when this round crossed one
    /// of its bounds. The bounds are judged in this order, and a later
    /// bound's count moves only when every earlier bound held.
    fn give_up_reason(
        &mut self,
        state: &mut DrainState<'_>,
        evidence: &RoundEvidence,
    ) -> Option<&'static str> {
        observation_lost(state, evidence.observation_unavailable)
            .or_else(|| {
                blocked_by_static_hold(state, evidence.placed, self.launch.options.max_parallel)
            })
            .or_else(|| self.fleet_went_silent(evidence))
            .or_else(|| self.fleet_is_occupied(state, evidence))
            .or_else(|| self.fleet_is_barren(state, evidence))
    }

    /// Waits for an external release only when a successful placement read
    /// found a host the queued job could use if it had enough free slots.
    fn fleet_is_occupied(
        &mut self,
        state: &DrainState<'_>,
        evidence: &RoundEvidence,
    ) -> Option<&'static str> {
        if evidence.closed {
            return self
                .occupied_since
                .take()
                .map(|_| "otherwise eligible hosts stayed occupied until the window closed");
        }
        if waiting_on_occupied_hosts(
            evidence.finished,
            !nothing_to_watch(state),
            evidence.occupied_hosts,
        ) {
            self.occupied_since.get_or_insert_with(self.clock);
        } else {
            self.occupied_since = None;
        }
        if self.launch.manifest.manifest.window.is_some() {
            return None;
        }
        let bound = self.launch.options.occupied_wait?;
        self.occupied_since
            .filter(|since| occupied_wait_expired(*since, (self.clock)(), bound))
            .map(|_| "otherwise eligible hosts remained occupied for two hours")
    }

    /// Whether no host answered anything for the bound of consecutive rounds
    /// that reached out.
    fn fleet_went_silent(&mut self, evidence: &RoundEvidence) -> Option<&'static str> {
        // The launched jobs are detached and unaffected; what is over is this
        // client's ability to watch them, and saying so beats spinning.
        // Requiring `in_flight` to be empty here — as an earlier draft did —
        // meant a drain that lost its fleet mid-run never returned at all,
        // because unobservable jobs never leave `in_flight`.
        if evidence.attempted && evidence.answered == 0 {
            self.silent_rounds += 1;
        } else {
            self.silent_rounds = 0;
        }
        (self.silent_rounds >= SILENT_ROUNDS_BEFORE_GIVING_UP)
            .then_some("the fleet stopped answering before this could be placed")
    }

    /// Whether a reachable, unsuitable fleet placed and finished nothing,
    /// with nothing to watch, for the bound of consecutive open rounds.
    fn fleet_is_barren(
        &mut self,
        state: &DrainState<'_>,
        evidence: &RoundEvidence,
    ) -> Option<&'static str> {
        // A reachable fleet with nothing running and no otherwise-eligible
        // occupied host will not improve on its own: no job will finish and
        // free a slot.
        if !evidence.closed
            && evidence.placed == 0
            && evidence.finished == 0
            && evidence.answered > 0
            && evidence.occupied_hosts == 0
            && nothing_to_watch(state)
        {
            self.barren_rounds += 1;
        } else {
            self.barren_rounds = 0;
        }
        (self.barren_rounds >= BARREN_ROUNDS_BEFORE_GIVING_UP)
            .then_some("no host ever had room for it")
    }
}

/// Whether this round leaves the drain waiting on other people's jobs alone.
///
/// A job placed and finished within one round leaves nothing to watch, so its
/// finish is the only sign of that progress. With nothing to watch every round
/// reads capacity, so no occupied host is a reading, not a skipped round.
const fn waiting_on_occupied_hosts(finished: usize, watching: bool, occupied_hosts: usize) -> bool {
    finished == 0 && !watching && occupied_hosts > 0
}

fn occupied_wait_expired(
    since: std::time::Instant,
    now: std::time::Instant,
    bound: std::time::Duration,
) -> bool {
    now.saturating_duration_since(since) >= bound
}

/// Whether the drain has anything left to place or to watch.
fn has_work(state: &DrainState<'_>) -> bool {
    !state.queue.is_empty() || !state.in_flight.is_empty() || state.has_earlier_observation_work()
}

/// Whether nothing this drain launched or inherited needs a poll.
fn nothing_to_watch(state: &DrainState<'_>) -> bool {
    state.in_flight.is_empty() && !state.has_earlier_observation_work()
}

/// Whether the drain ends before this round's observation: nothing is left
/// to place or watch, or the drain does not wait, in which case the queue a
/// closed window holds is reported unplaced with the window's reason.
fn ends_before_observing(
    state: &mut DrainState<'_>,
    wait_for_completion: bool,
    window_reason: Option<&str>,
) -> bool {
    if !has_work(state) {
        return true;
    }
    if wait_for_completion {
        return false;
    }
    if let Some(reason) = window_reason {
        unplace_queue(state, reason);
    }
    true
}

/// Reports every queued job unplaced, for `reason`.
fn unplace_queue(state: &mut DrainState<'_>, reason: &str) {
    for job in &state.queue {
        state.report.unplaced.push((job.index, reason.to_owned()));
    }
}

/// Whether the jobs holding the manifest's parallelism budget went
/// unobserved for the bound of consecutive rounds; a round with nothing to
/// watch, or one that heard every watched job, resets the count.
fn observation_lost(state: &mut DrainState<'_>, unavailable: bool) -> Option<&'static str> {
    if unavailable && !nothing_to_watch(state) {
        state.unavailable_observation_rounds += 1;
    } else {
        state.unavailable_observation_rounds = 0;
    }
    (state.unavailable_observation_rounds >= PRIOR_OBSERVATION_ROUNDS_BEFORE_GIVING_UP).then_some(
        "capacity-holding jobs could not be observed; their manifest parallelism budget remains reserved",
    )
}

/// Whether a terminal job's static hold leaves the whole `max_parallel`
/// budget taken with nothing placed and nothing to watch, so no release can
/// come.
fn blocked_by_static_hold(
    state: &DrainState<'_>,
    placed: usize,
    max_parallel: usize,
) -> Option<&'static str> {
    (placed == 0
        && !state.queue.is_empty()
        && nothing_to_watch(state)
        && state.capacity_used() >= max_parallel
        && state.has_static_capacity_hold())
    .then_some("a terminal job still holds the manifest max_parallel budget")
}

/// Whether the manifest's placement cap is spent with nothing in flight.
fn placement_cap_spent(options: &DrainOptions, state: &DrainState<'_>) -> bool {
    options
        .max_placements
        .is_some_and(|cap| state.placements >= cap)
        && state.in_flight.is_empty()
}

/// Whether a closed window leaves queued work waiting with nothing finished
/// and nothing to watch, so the drain sleeps the idle interval rather than
/// spinning until the window opens.
fn idles_until_open(state: &DrainState<'_>, evidence: &RoundEvidence) -> bool {
    evidence.closed && evidence.finished == 0 && !state.queue.is_empty() && nothing_to_watch(state)
}

/// The drain's report, with the jobs still in flight as running and, when
/// the drain reports them, the earlier jobs it inherited.
fn final_report(state: DrainState<'_>) -> DrainReport {
    let mut report = state.report;
    report.running = state.in_flight.into_values().collect();
    if state.report_earlier {
        append_earlier_report(&mut report, state.earlier.into_values());
    }
    report
}

/// Places as many queued jobs as the fleet and the parallelism cap allow.
///
/// Returns the number placed, how many hosts answered — or `None` when no host
/// was contacted at all — and whether a capacity snapshot was taken. That
/// distinction is what lets the caller tell "the fleet is full" from "the
/// fleet is gone" and maintain the external refresh deadline.
async fn place_round(
    context: &RoundContext<'_, '_>,
    state: &mut DrainState<'_>,
    worth_asking: bool,
    admission: &mut Option<&mut dyn MatrixAdmission>,
) -> (usize, Option<usize>, bool, bool, Option<JobClientError>) {
    if state.queue.is_empty() || state.capacity_used() >= context.options.max_parallel {
        // No attempt was made, so this round has nothing to say about whether
        // the fleet is there. `None` is that answer; a number would be a claim.
        return (0, None, false, false, None);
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
        return (0, None, false, false, None);
    }
    let mut round = RoundState::read(
        context.client,
        context.hosts,
        context.manifest,
        context.options,
    )
    .await;
    let occupied = round.has_occupied_for_queue(&state.queue, context.options);
    let error = context
        .place_queued(&mut round, state, admission)
        .await
        .err();
    (round.placed, Some(round.answered), true, occupied, error)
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

    /// Whether any queued job has an admitted, unreserved host that would fit
    /// by tags, host set and total slots but is short of free slots.
    fn has_occupied_for_queue(
        &self,
        queue: &std::collections::VecDeque<&PlannedJob>,
        options: &DrainOptions,
    ) -> bool {
        queue.iter().any(|job| {
            self.room.iter().any(|candidate| {
                options
                    .host_sets
                    .get(&job.on)
                    .is_none_or(|names| names.contains(&candidate.host.name))
                    && placement::reservation_reason(candidate.host, &job.on, self.now).is_none()
                    && job
                        .require
                        .iter()
                        .all(|tag| candidate.host.tags.iter().any(|actual| actual == tag))
                    && candidate.free < job.slots
                    && candidate.host.slots >= job.slots
            })
        })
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
    let (host_ids, unresolved) = polled_hosts(state, watched_ids(state, watch_earlier));
    let mut polls = Vec::with_capacity(host_ids.len());
    for (host, ids) in &host_ids {
        polls.push(async { client.poll(host, ids).await });
    }
    let results = crate::fanout::buffered(polls, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut tally = Tally {
        finished: 0,
        polled: 0,
        unavailable: unresolved,
    };
    for ((host, ids), result) in host_ids.iter().zip(results) {
        let Ok(poll) = result else {
            tally.unavailable = true;
            continue;
        };
        tally.polled += 1;
        let answer = HostPoll {
            client,
            observer,
            host,
            boot_id: &poll.boot_id,
        };
        answer
            .apply(&poll.jobs, ids, state, admission, &mut tally)
            .await;
    }
    (tally.finished, Some(tally.polled), tally.unavailable)
}

/// The ids each host is asked about this round: every job in flight and,
/// when the round watches earlier work, the earlier and quiescing jobs that
/// still owe an answer.
fn watched_ids(
    state: &DrainState<'_>,
    watch_earlier: bool,
) -> BTreeMap<String, std::collections::BTreeSet<JobId>> {
    let own = state
        .in_flight
        .values()
        .map(|outcome| (&outcome.host, &outcome.id));
    let earlier = watch_earlier
        .then(|| earlier_watched(state))
        .into_iter()
        .flatten();
    let mut ids_by_host = BTreeMap::<String, std::collections::BTreeSet<JobId>>::new();
    for (host, id) in own.chain(earlier) {
        ids_by_host
            .entry(host.clone())
            .or_default()
            .insert(id.clone());
    }
    ids_by_host
}

/// The earlier jobs that still need observation and, while queued work
/// waits on a release, the earlier and quiescing jobs watched to quiescence.
fn earlier_watched<'s>(state: &'s DrainState<'_>) -> impl Iterator<Item = (&'s String, &'s JobId)> {
    let permits = state.awaits_release();
    let earlier = state
        .earlier
        .iter()
        .filter(move |(_, earlier)| {
            earlier.needs_observation() || (permits && earlier.release.is_watching())
        })
        .map(|((host, id), _)| (host, id));
    let quiescing = state
        .quiescing
        .keys()
        .filter(move |_| permits)
        .map(|(host, id)| (host, id));
    earlier.chain(quiescing)
}

/// Each watched host the drain can poll, with its ids, and whether a watched
/// host is outside the drain's observation hosts, which leaves the round
/// unavailable. Hosts are cloned so the answers can be applied to `state`.
fn polled_hosts(
    state: &DrainState<'_>,
    ids_by_host: BTreeMap<String, std::collections::BTreeSet<JobId>>,
) -> (Vec<(Host, Vec<JobId>)>, bool) {
    let mut unresolved = false;
    let mut host_ids = Vec::new();
    for (name, ids) in ids_by_host {
        match state
            .observation_hosts
            .iter()
            .find(|host| host.name == name)
        {
            Some(host) => host_ids.push((host.clone(), ids.into_iter().collect())),
            None => unresolved = true,
        }
    }
    (host_ids, unresolved)
}

/// What one observation round adds up to.
struct Tally {
    /// Watched jobs that finished or released what they held.
    finished: usize,
    /// Hosts whose poll answered.
    polled: usize,
    /// Whether a watched job went without an attributable answer.
    unavailable: bool,
}

/// One host's poll answer, applied to the drain one observation at a time.
struct HostPoll<'p, 'c> {
    client: &'p JobClient<'c>,
    observer: &'p dyn DrainObserver,
    host: &'p Host,
    boot_id: &'p str,
}

impl HostPoll<'_, '_> {
    /// Applies the observation of every requested id this drain watches on
    /// this host; a requested id the poll did not return leaves the round
    /// unavailable.
    async fn apply(
        &self,
        observations: &[crate::job::JobObservation],
        ids: &[JobId],
        state: &mut DrainState<'_>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        tally: &mut Tally,
    ) {
        let mut seen = std::collections::BTreeSet::new();
        for observation in observations {
            let key = (self.host.name.clone(), observation.id.clone());
            if !ids.contains(&observation.id) || !speaks_for(state, &key) {
                continue;
            }
            seen.insert(observation.id.clone());
            self.apply_one(observation, &key, state, admission, tally)
                .await;
        }
        if ids.iter().any(|id| !seen.contains(id)) {
            tally.unavailable = true;
        }
    }

    /// Applies one watched job's observation: the coordinated run hears it
    /// first, then a quiescing job moves along its release, and a job with
    /// an attributable status takes it.
    async fn apply_one(
        &self,
        observation: &crate::job::JobObservation,
        key: &(String, JobId),
        state: &mut DrainState<'_>,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        tally: &mut Tally,
    ) {
        let release_failed = self.release_failed(admission, observation).await;
        tally.unavailable |= release_failed;
        let release_evidence = release_evidence(observation, release_failed, admission.as_deref());
        tally.finished += settle_quiescing(state, key, release_evidence);
        if observation.liveness_error.is_some() {
            tally.unavailable = true;
            if let Some(earlier) = state.earlier.get_mut(key) {
                let status = observation.reconcile(self.boot_id);
                earlier.update_observation(Some((status, true)), release_evidence);
            }
            // A diagnostic cannot replace the last attributable status or
            // authorize a finish hook, capacity release, cancellation, or
            // lost-job reclaim, even if reconcile returns terminal raw data.
            return;
        }
        let status = observation.reconcile(self.boot_id);
        tally.finished += self
            .observe_earlier(state, key, &status, release_evidence)
            .await;
        tally.finished += self.observe_own(state, key, status, release_evidence).await;
    }

    /// Hands the observation to the coordinated run, which releases a permit
    /// on quiescence; whether that failed.
    async fn release_failed(
        &self,
        admission: &mut Option<&mut dyn MatrixAdmission>,
        observation: &crate::job::JobObservation,
    ) -> bool {
        let Some(driver) = admission.as_deref_mut() else {
            return false;
        };
        driver
            .observed(&self.host.name, self.boot_id, observation)
            .await
            .is_err()
    }

    /// Takes an earlier job's attributable status.
    async fn observe_earlier(
        &self,
        state: &mut DrainState<'_>,
        key: &(String, JobId),
        status: &JobStatus,
        release_evidence: (bool, bool),
    ) -> usize {
        let Some(earlier) = state.earlier.get_mut(key) else {
            return 0;
        };
        let update = earlier.update_observation(Some((status.clone(), false)), release_evidence);
        self.reclaim_if_lost(status, &key.1, &earlier.outcome).await;
        usize::from(update.released)
    }

    /// Takes an own job's status; a terminal one leaves flight, keeps what
    /// it still holds and is reported finished.
    async fn observe_own(
        &self,
        state: &mut DrainState<'_>,
        key: &(String, JobId),
        status: JobStatus,
        release_evidence: (bool, bool),
    ) -> usize {
        let Some(outcome) = own_outcome(state, key) else {
            return 0;
        };
        outcome.status = status;
        if !outcome.status.is_terminal() {
            return 0;
        }
        let done = outcome.clone();
        state.in_flight.remove(&key.1);
        self.reclaim_if_lost(&done.status, &key.1, &done).await;
        keep_hold(state, key, &done, release_evidence);
        self.observer.finished(&done);
        state.report.finished.push(done);
        1
    }

    /// Reclaims a lost job's slots. A failed reclaim is reported, never fatal
    /// and never dropped: the host keeps those slots until a later reclaim
    /// succeeds.
    async fn reclaim_if_lost(&self, status: &JobStatus, id: &JobId, outcome: &JobOutcome) {
        if *status == JobStatus::Lost
            && let Err(error) = self.client.reclaim_lost(self.host, id).await
        {
            self.observer.reclaim_failed(outcome, &error);
        }
    }
}

/// This drain's own in-flight record for the observed job, when it was
/// placed on the polled host.
fn own_outcome<'s>(
    state: &'s mut DrainState<'_>,
    (host, id): &(String, JobId),
) -> Option<&'s mut JobOutcome> {
    state
        .in_flight
        .get_mut(id)
        .filter(|outcome| outcome.host == *host)
}

/// Whether the observation speaks for one of this drain's records: its own
/// job on that host, an earlier job, or a quiescing one.
fn speaks_for(state: &DrainState<'_>, key: &(String, JobId)) -> bool {
    state
        .in_flight
        .get(&key.1)
        .is_some_and(|outcome| outcome.host == key.0)
        || state.earlier.contains_key(key)
        || state.quiescing.contains_key(key)
}

/// Whether a finished job may still hold what it ran with, and whether the
/// coordinated run still counts its permit. Read after `observed`, which
/// releases the permit on quiescence. The group is not consulted: after
/// `killed` the supervisor releases the slot lease even if a member outlives
/// the kill.
fn release_evidence(
    observation: &crate::job::JobObservation,
    release_failed: bool,
    admission: Option<&dyn MatrixAdmission>,
) -> (bool, bool) {
    (
        observation.liveness_error.is_some() || observation.supervisor_alive || release_failed,
        admission.is_some_and(|driver| driver.holds_permit(observation.id.as_str())),
    )
}

/// Moves a quiescing job one poll along its release (see [`Release`]), and
/// counts it finished once it has released what it held.
fn settle_quiescing(
    state: &mut DrainState<'_>,
    key: &(String, JobId),
    (watching, permit): (bool, bool),
) -> usize {
    let Some(polls) = state.quiescing.get(key).copied() else {
        return 0;
    };
    match Release::Watching(polls).next(watching, permit) {
        Release::Watching(polls) => {
            state.quiescing.insert(key.clone(), polls);
            0
        }
        Release::Held => {
            state.quiescing.remove(key);
            if let Some(done) = state
                .report
                .finished
                .iter()
                .find(|outcome| outcome.id == key.1)
            {
                state.terminal_holds.insert(key.1.clone(), done.clone());
            }
            0
        }
        Release::Done => {
            state.quiescing.remove(key);
            1
        }
    }
}

/// What a finished own job still holds: a slot-holding terminal status
/// (`unkillable`) is a static hold, and otherwise its release evidence
/// decides whether it quiesces, holds, or is done (see [`Release`]).
fn keep_hold(
    state: &mut DrainState<'_>,
    key: &(String, JobId),
    done: &JobOutcome,
    (watching, permit): (bool, bool),
) {
    let release = if done.status.holds_slots() {
        Release::Held
    } else {
        Release::Done.next(watching, permit)
    };
    match release {
        Release::Watching(polls) => {
            state.quiescing.insert(key.clone(), polls);
        }
        Release::Held => {
            state.terminal_holds.insert(key.1.clone(), done.clone());
        }
        Release::Done => {}
    }
}

#[cfg(test)]
mod occupied_wait_tests {
    #[test]
    fn only_a_round_of_occupied_hosts_without_progress_or_own_work_waits() {
        assert!(super::waiting_on_occupied_hosts(0, false, 1));
        assert!(!super::waiting_on_occupied_hosts(1, false, 1));
        assert!(!super::waiting_on_occupied_hosts(0, true, 1));
        assert!(!super::waiting_on_occupied_hosts(0, false, 0));
    }

    #[test]
    fn occupied_wait_expires_at_two_hours_on_the_injected_monotonic_clock() {
        let since = std::time::Instant::now();
        assert!(!super::occupied_wait_expired(
            since,
            since + std::time::Duration::from_secs(2 * 60 * 60 - 1),
            crate::schedule::OCCUPIED_FLEET_WAIT,
        ));
        assert!(super::occupied_wait_expired(
            since,
            since + std::time::Duration::from_secs(2 * 60 * 60),
            crate::schedule::OCCUPIED_FLEET_WAIT,
        ));
    }
}
