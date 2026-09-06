//! Placement and the queue drain loop.
//!
//! The scheduler is client-side and in-process. Nothing runs on any target, so
//! the queue exists only while a client is draining it — a limitation stated
//! rather than hidden, and the reason the standard operating mode is
//! `spacedeck submit --drain` inside a session on an always-on host. Jobs
//! already launched survive the client's death; the *queue* pauses, and
//! `resume` picks it up, possibly from a different machine.
//!
//! Two facts shape everything here.
//!
//! **Capacity is read from targets, never remembered.** A client that counts
//! only the jobs it launched double-books the moment a second client exists,
//! and the documented topology has several. Every placement round re-reads
//! occupancy from the hosts themselves.
//!
//! **Placement is a decision about slots and labels, not about GPUs.** A GPU is
//! a capability that *feeds* the slot count; a fleet with no GPUs at all
//! schedules exactly the same way.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{JobClient, JobClientError, SubmitRequest};
use crate::manifest::{Manifest, PlannedJob, Prefer};

/// How often the poller runs while a manifest is draining.
pub const ACTIVE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// How often the poller runs when nothing is draining.
pub const IDLE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(15);

/// Consecutive rounds with no answer from any host before a drain gives up.
const SILENT_ROUNDS_BEFORE_GIVING_UP: u32 = 10;

/// Consecutive rounds on a reachable but immovable fleet before giving up.
const BARREN_ROUNDS_BEFORE_GIVING_UP: u32 = 60;

/// One host's state during a placement round.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate<'a> {
    /// The host itself.
    pub host: &'a Host,
    /// Slots free right now, as the host reports them.
    pub free: u32,
    /// This round's telemetry, when the manifest asked for a preference.
    pub sample: Option<crate::telemetry::HostSample>,
}

impl<'a> Candidate<'a> {
    /// A candidate with no sample.
    #[must_use]
    pub fn new(host: &'a Host, free: u32) -> Self {
        Self {
            host,
            free,
            sample: None,
        }
    }

    /// The hottest GPU's temperature, when any GPU reported one.
    fn gpu_temp(&self) -> Option<u32> {
        self.sample
            .as_ref()
            .and_then(|s| s.gpus.iter().map(|g| g.temperature_c).max())
    }

    /// The one-minute load average, when the host answered.
    fn load(&self) -> Option<f64> {
        self.sample.as_ref().and_then(|s| s.load.map(|l| l[0]))
    }

    /// Slots in use, by lease.
    fn used(&self) -> u32 {
        self.host.slots.saturating_sub(self.free)
    }
}

/// Chooses a host for one job, or `None` when nothing fits.
///
/// **Fill-first with a round-robin tiebreak.** Among the hosts that satisfy the
/// job's tag constraints and have room, the one with the *fewest* free slots
/// wins, so a fleet fills machine by machine instead of scattering a sweep
/// across every card in it. That matters more than it sounds: a run spread
/// one-job-per-host leaves no host able to take a later two-slot job, and
/// packing is also what lets idle machines actually go idle.
///
/// The tiebreak advances `cursor`, so a run of identical single-slot jobs on an
/// empty fleet still spreads rather than piling onto whichever host sorts
/// first — the degenerate case fill-first would otherwise handle badly.
///
/// With a `prefer`, the tie among equally free hosts is broken by that
/// preference first and the cursor second: `coolest` takes the host whose
/// hottest GPU is coolest, `least-loaded` the lowest one-minute load,
/// `fewest-jobs` the fewest leased slots. A host without the figure sorts
/// last; `coolest` among hosts with no GPU temperature at all is
/// `least-loaded`.
#[must_use]
pub fn choose<'a>(
    job: &PlannedJob,
    candidates: &[Candidate<'a>],
    cursor: &mut usize,
    prefer: Option<Prefer>,
) -> Option<&'a Host> {
    let mut eligible: Vec<usize> = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            job.require
                .iter()
                .all(|tag| candidate.host.tags.iter().any(|t| t == tag))
                && candidate.free >= job.slots
        })
        .map(|(index, _)| index)
        .collect();

    if eligible.is_empty() {
        return None;
    }

    // Fewest free slots first; the host name breaks the sort so the order does
    // not depend on inventory iteration order, which would make `--plan`
    // unreproducible.
    eligible.sort_by(|&a, &b| {
        candidates[a]
            .free
            .cmp(&candidates[b].free)
            .then_with(|| candidates[a].host.name.cmp(&candidates[b].host.name))
    });

    let tightest = candidates[eligible[0]].free;
    let mut tied: Vec<usize> = eligible
        .into_iter()
        .filter(|&i| candidates[i].free == tightest)
        .collect();
    if let Some(prefer) = prefer {
        tied = preferred(candidates, &tied, prefer);
    }
    let pick = tied[*cursor % tied.len()];
    *cursor = cursor.wrapping_add(1);
    Some(candidates[pick].host)
}

/// The subset of `tied` a preference picks, in the same order.
///
/// Never empty when `tied` is not: a preference narrows a tie and cannot
/// refuse a host, because it is a preference and not a constraint.
fn preferred(candidates: &[Candidate<'_>], tied: &[usize], prefer: Prefer) -> Vec<usize> {
    let effective = match prefer {
        // Where no tied host reports a GPU temperature the question has no
        // answer, and the honest fallback is the load.
        Prefer::Coolest if tied.iter().all(|&i| candidates[i].gpu_temp().is_none()) => {
            Prefer::LeastLoaded
        }
        other => other,
    };
    // A missing figure sorts after every present one: an unreachable host is
    // still a candidate — it had a free slot when asked — but it is not the
    // host the preference would name.
    let key = |i: usize| -> (bool, u64) {
        match effective {
            Prefer::Coolest => candidates[i]
                .gpu_temp()
                .map_or((true, 0), |t| (false, u64::from(t))),
            Prefer::LeastLoaded => candidates[i]
                .load()
                .map_or((true, 0), |l| (false, load_key(l))),
            Prefer::FewestJobs => (false, u64::from(candidates[i].used())),
        }
    };
    let best = tied.iter().map(|&i| key(i)).min();
    tied.iter()
        .copied()
        .filter(|&i| Some(key(i)) == best)
        .collect()
}

/// A load average as an ordering key, in hundredths and never negative.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn load_key(load: f64) -> u64 {
    (load.max(0.0) * 100.0).round() as u64
}

/// Knobs for a drain.
#[derive(Debug, Clone)]
pub struct DrainOptions {
    /// Most jobs from this manifest running at once.
    pub max_parallel: usize,
    /// Whether to place onto hosts probed `degraded`.
    pub allow_degraded: bool,
    /// Log cap for every job.
    pub log_cap_bytes: u64,
    /// How long to wait between polls while jobs are in flight.
    pub poll_interval: std::time::Duration,
    /// Stop after this many jobs have been placed; `None` drains everything.
    ///
    /// Exists for tests and for `--limit`, not as a scheduling policy.
    pub max_placements: Option<usize>,
    /// Whether to keep watching after everything placeable has been placed.
    ///
    /// False is `submit` without `--drain`: place what fits and return, leaving
    /// the jobs running. A detached job does not need a client, so waiting for
    /// one would make `submit` block for the job's whole lifetime — which is
    /// precisely the behaviour R5 exists to avoid.
    pub wait_for_completion: bool,
    /// Variable names lifted from this client's environment into every job's.
    ///
    /// `defaults.env_passthrough` in the configuration. It was parsed and
    /// defaulted and then read by nothing, so a fleet configured to forward an
    /// API key forwarded no such thing: the jobs ran without it, which for a
    /// logging client means succeeding while recording nothing.
    ///
    /// A name that is not set locally is skipped rather than exported empty. An
    /// empty `WANDB_API_KEY` is not the same as an absent one — the first looks
    /// to a library like a credential and fails deep inside it.
    pub env_passthrough: Vec<String>,
    /// Which hosts each `on` expression resolves to.
    ///
    /// A `[job]` block may narrow placement with its own `on`, which `expand`
    /// resolves onto every planned job — and which placement then ignored
    /// entirely, so a job saying `on = "edge"` went wherever the *manifest's*
    /// host set allowed. The expression cannot be resolved here, because
    /// resolving one needs the inventory and this module has none, so the
    /// caller resolves each distinct expression once and passes the answer.
    ///
    /// An expression with no entry places no restriction. That keeps a caller
    /// that has nothing to say from accidentally forbidding every host.
    pub host_sets: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Cap on zero-slot jobs per host, from `limits.max_tenants`.
    ///
    /// A manifest with `slots_per_job = 0` places jobs the slot mutex cannot
    /// see, so without this the cap the CLI spec documents applies to nothing.
    pub max_tenants: Option<usize>,
    /// The sampler a manifest's `prefer` reads one fresh sample per round
    /// from. Absent, a preference is named in the plan and breaks no tie.
    ///
    /// Passed in rather than built here so that the face's ring — the one
    /// `status` appends to — is the one these samples land in too.
    pub sampler: Option<std::sync::Arc<crate::telemetry::Sampler>>,
}

impl Default for DrainOptions {
    fn default() -> Self {
        Self {
            max_parallel: 8,
            allow_degraded: false,
            log_cap_bytes: crate::launch::DEFAULT_LOG_CAP_BYTES,
            poll_interval: ACTIVE_POLL_INTERVAL,
            max_placements: None,
            wait_for_completion: true,
            env_passthrough: Vec::new(),
            host_sets: BTreeMap::new(),
            max_tenants: None,
            sampler: None,
        }
    }
}

/// What happened to one job during a drain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobOutcome {
    /// Its index in the manifest's expansion.
    pub index: usize,
    /// The id it was given.
    pub id: JobId,
    /// Where it ran.
    pub host: String,
    /// Its label, if the manifest set one.
    pub tag: Option<String>,
    /// How it ended.
    pub status: JobStatus,
    /// Slots it holds, for the ledger.
    pub slots: u32,
    /// When this client placed it, milliseconds since the Unix epoch on this
    /// client's clock — the start of the wall time the ledger charges.
    pub placed_at_unix_ms: u64,
}

/// The result of draining a manifest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrainReport {
    /// Every job that was launched, in completion order.
    pub finished: Vec<JobOutcome>,
    /// Jobs still running when the drain returned.
    pub running: Vec<JobOutcome>,
    /// Matrix points that were never placed, with the reason.
    pub unplaced: Vec<(usize, String)>,
}

impl DrainReport {
    /// Jobs that ran to completion with exit code zero.
    #[must_use]
    pub fn succeeded(&self) -> usize {
        self.finished
            .iter()
            .filter(|j| j.status.is_success())
            .count()
    }

    /// Jobs that reached a terminal state without succeeding.
    #[must_use]
    pub fn failed(&self) -> usize {
        self.finished.len() - self.succeeded()
    }
}

/// Something that wants to hear about a drain as it happens.
///
/// A trait rather than a channel because the two consumers want different
/// things: the CLI prints a line, the MCP face turns each event into a
/// subscription message, and neither should have to drain a queue it did not
/// ask for.
pub trait DrainObserver: Send + Sync {
    /// A job was launched.
    fn placed(&self, _outcome: &JobOutcome) {}
    /// A job reached a terminal state.
    fn finished(&self, _outcome: &JobOutcome) {}
    /// A matrix point could not be placed on this round.
    fn waiting(&self, _index: usize, _reason: &str) {}
}

/// An observer that does nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct SilentObserver;

impl DrainObserver for SilentObserver {}

/// The moving parts of one drain, kept together so the round functions can be
/// read on their own.
struct DrainState<'a> {
    queue: Vec<&'a PlannedJob>,
    in_flight: BTreeMap<JobId, JobOutcome>,
    cursor: usize,
    placements: usize,
    report: DrainReport,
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
    let mut state = DrainState {
        queue: planned.iter().collect(),
        in_flight: BTreeMap::new(),
        cursor: 0,
        placements: 0,
        report: DrainReport::default(),
    };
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

    while !state.queue.is_empty() || !state.in_flight.is_empty() {
        let (placed, placement_contacts) =
            place_round(client, hosts, manifest, options, observer, &mut state).await;

        if state.in_flight.is_empty() && state.queue.is_empty() {
            break;
        }
        if !options.wait_for_completion {
            break;
        }

        let (finished, poll_contacts) =
            observe_round(client, hosts, options, observer, &mut state).await;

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

        if placed == 0 && finished == 0 && answered > 0 {
            barren_rounds += 1;
            // A reachable fleet with nothing running and nothing placeable will
            // not improve on its own: no job is going to finish and free a slot.
            if barren_rounds >= BARREN_ROUNDS_BEFORE_GIVING_UP && state.in_flight.is_empty() {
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
    }

    let mut report = state.report;
    report.running = state.in_flight.into_values().collect();
    Ok(report)
}

/// Places as many queued jobs as the fleet and the parallelism cap allow.
///
/// Returns the number placed, and how many hosts answered — or `None` when no
/// host was contacted at all. That distinction is what lets the caller tell
/// "the fleet is full" from "the fleet is gone".
// One line over the limit for the drain's one loop, which reads top to bottom.
#[allow(clippy::too_many_lines)]
async fn place_round(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    state: &mut DrainState<'_>,
) -> (usize, Option<usize>) {
    if state.queue.is_empty() || state.in_flight.len() >= options.max_parallel {
        // No attempt was made, so this round has nothing to say about whether
        // the fleet is there. `None` is that answer; a number would be a claim.
        return (0, None);
    }
    let mut room = read_capacity(client, hosts).await;
    let seen = Some(room.len());
    let mut placed = 0usize;
    if let (Some(_), Some(sampler)) = (manifest.manifest.prefer, &options.sampler) {
        sample_room(client, hosts, sampler, &mut room).await;
    }

    // `in_flight` already grows on each placement, so adding `placed` counts
    // every new job twice and halves the effective cap: `max_parallel = 8`
    // placed four. Found by a five-job manifest on a two-slot host placing one.
    while !state.queue.is_empty() && state.in_flight.len() < options.max_parallel {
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
        let eligible: Vec<Candidate<'_>> = match options.host_sets.get(&job.on) {
            Some(names) => room
                .iter()
                .filter(|candidate| names.contains(&candidate.host.name))
                .cloned()
                .collect(),
            None => room.clone(),
        };
        let Some(host) = choose(job, &eligible, &mut state.cursor, manifest.manifest.prefer) else {
            observer.waiting(
                job.index,
                if eligible.is_empty() && !room.is_empty() {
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
        let id = crate::job::JobId::mint();
        let rendered = match job.render(manifest, id.as_str(), &host_name) {
            Ok(rendered) => rendered,
            Err(error) => {
                // A template failure is permanent for this job, so it leaves
                // the queue instead of being retried every round.
                state.queue.remove(0);
                state.report.unplaced.push((job.index, error.to_string()));
                continue;
            }
        };

        let mut env = rendered.env;
        // The manifest's own values win: a job that sets a variable explicitly
        // meant that value, and a passthrough silently overriding it would be
        // the configuration reaching past the thing it is configuring.
        for (key, value) in crate::env::lift(&options.env_passthrough) {
            env.entry(key).or_insert(value);
        }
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
            slots: job.slots,
            log_cap_bytes: options.log_cap_bytes,
            allow_degraded: options.allow_degraded,
            max_tenants: options.max_tenants,
            id: Some(id),
        };
        match client.submit(host, &request).await {
            Ok(id) => {
                state.queue.remove(0);
                state.placements += 1;
                placed += 1;
                if let Some(slot) = room.iter_mut().find(|c| c.host.name == host_name) {
                    slot.free = slot.free.saturating_sub(job.slots);
                }
                let outcome = JobOutcome {
                    index: job.index,
                    id: id.clone(),
                    host: host_name,
                    tag: rendered.tag,
                    status: JobStatus::Launching,
                    slots: job.slots,
                    placed_at_unix_ms: crate::ring::now_unix_ms(),
                };
                observer.placed(&outcome);
                state.in_flight.insert(id, outcome);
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
                state.queue.remove(0);
                state.report.unplaced.push((job.index, error.to_string()));
            }
        }
    }
    (placed, seen)
}

/// Polls every host once and harvests whatever reached a terminal state.
async fn observe_round(
    client: &JobClient<'_>,
    hosts: &[Host],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    state: &mut DrainState<'_>,
) -> (usize, Option<usize>) {
    if state.in_flight.is_empty() {
        // Nothing to watch, so this round says nothing about reachability.
        return (0, None);
    }
    tokio::time::sleep(options.poll_interval).await;
    let ids: Vec<JobId> = state.in_flight.keys().cloned().collect();
    let mut finished = 0usize;
    let mut polled = 0usize;
    // One exec per host, carrying every job on it — O(hosts), not O(jobs) —
    // and the hosts in parallel with a bound. Serially, a round cost the sum of
    // every host's latency and a fleet with one machine down paid a full
    // `connect_timeout` per round, per host after it; the HTTP `jobs` handler
    // had already fixed this for itself, which is the definition of a fix in
    // the wrong place.
    // `buffered` rather than `for_each_host`, because this closure borrows the
    // id list and the client from the enclosing frame and cannot satisfy the
    // higher-ranked bound the by-host helper needs. Same bound, same order.
    // The futures are built in a loop rather than by `map`, because a closure
    // that borrows the id list would have to satisfy a higher-ranked bound it
    // cannot; each future here borrows one `host` for one concrete lifetime.
    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(async { client.poll(host, &ids).await });
    }
    let polls = crate::fanout::buffered(polls, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    for (host, poll) in hosts.iter().zip(polls) {
        let Ok(poll) = poll else {
            continue;
        };
        polled += 1;
        for observation in &poll.jobs {
            let Some(outcome) = state.in_flight.get_mut(&observation.id) else {
                continue;
            };
            let status = observation.reconcile(&poll.boot_id);
            outcome.status = status.clone();
            if status.is_terminal() {
                let done = outcome.clone();
                state.in_flight.remove(&observation.id);
                // A lost job's supervisor never ran its release, so its leases
                // are still held by nobody. Reclaiming here keeps a long drain
                // from watching the fleet's capacity shrink every time a host
                // reboots under it.
                if status == JobStatus::Lost {
                    let _ = client.reclaim_lost(host, &observation.id).await;
                }
                observer.finished(&done);
                state.report.finished.push(done);
                finished += 1;
            }
        }
    }
    (finished, Some(polled))
}

/// Attaches one fresh telemetry sample to every candidate.
///
/// Only when a preference will read it: the same O(hosts) round trip occupancy
/// already paid, and no ring needed. A host that did not answer keeps no
/// sample and sorts last under the preference, without ceasing to be a
/// candidate.
async fn sample_room(
    client: &JobClient<'_>,
    hosts: &[Host],
    sampler: &crate::telemetry::Sampler,
    room: &mut [Candidate<'_>],
) {
    let fresh = sampler
        .sample(client.transport(), hosts, room.len().max(1))
        .await;
    for candidate in room {
        candidate.sample = fresh
            .iter()
            .find(|s| s.host == candidate.host.name)
            .cloned();
    }
}

/// Reads free capacity from every host, skipping the ones that do not answer.
///
/// An unreachable host is simply not a candidate this round. Treating it as an
/// error would abort a fleet-wide drain because one machine rebooted, which is
/// the opposite of what a fleet tool is for.
async fn read_capacity<'a>(client: &JobClient<'_>, hosts: &'a [Host]) -> Vec<Candidate<'a>> {
    // In parallel with a bound, for the reason `observe_round` is: this is the
    // read that decides where the next job goes, and paying for it one host at
    // a time made placement the slowest step of a drain on a fleet of any size.
    // The order of the results is the order of `hosts`, which placement depends
    // on — `buffered` preserves it.
    let mut reads = Vec::with_capacity(hosts.len());
    for host in hosts {
        reads.push(async move {
            let occupancy = client.occupancy(host).await.ok()?;
            let mut free = occupancy.free();
            // `strict_gpu = true` is Q-CLI reference's settled answer: on this host, a GPU
            // that somebody else is already using is not capacity, whatever the
            // lease tree says. The lease is per UNIX user, so it cannot see a
            // colleague's work at all — which is exactly the gap this closes,
            // and the key had been read by nothing.
            //
            // Only for hosts that asked. The default stays soft, and a host
            // that did not opt in is scheduled on its leases as before, so this
            // costs one extra round trip per opted-in host per round and none
            // elsewhere.
            if host.strict_gpu && free > 0 {
                if let Ok(foreign) = client.foreign_gpu_groups(host).await {
                    if foreign > 0 {
                        free = 0;
                    }
                }
            }
            Some(free)
        });
    }
    let reads = crate::fanout::buffered(reads, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut out = Vec::with_capacity(hosts.len());
    for (host, free) in hosts.iter().zip(reads) {
        let Some(free) = free else {
            continue;
        };
        out.push(Candidate::new(host, free));
    }
    out
}

/// A candidate pool, and which hosts each job-level `on` expression names.
pub type PlacementScope = (
    Vec<Host>,
    BTreeMap<String, std::collections::BTreeSet<String>>,
);

/// Resolves every job-level `on` in a planned set, and widens the pool to
/// match.
///
/// A job may name its own host set, narrower or wider than the manifest's.
/// [`drain`] filters candidates by [`DrainOptions::host_sets`], so a face that
/// leaves that map empty places such a job anywhere the manifest's set reaches
/// — which is the 4.1 class of bug, from the other side. In the core rather
/// than in one face so that the CLI and the MCP server cannot disagree about
/// where a job is allowed to land.
///
/// `manifest_hosts` is what `manifest_expression` already resolved to; jobs
/// inheriting that expression get exactly that set, unresolved again, so an
/// operator's `--on` narrowing holds. Every other expression goes through
/// `hosts_for`, and its hosts join the pool.
///
/// # Errors
///
/// Whatever `hosts_for` returns for an expression it cannot resolve.
pub fn resolve_job_host_sets(
    planned: &[PlannedJob],
    manifest_hosts: &[Host],
    manifest_expression: &str,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<PlacementScope, String> {
    use std::collections::BTreeSet;

    let mut sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut hosts = manifest_hosts.to_vec();

    for expression in planned
        .iter()
        .map(|job| job.on.clone())
        .collect::<BTreeSet<_>>()
    {
        if expression == manifest_expression {
            // The ordinary case, and the one worth not paying for: every job
            // inherits the manifest's set, which is already resolved.
            sets.insert(
                expression,
                manifest_hosts.iter().map(|h| h.name.clone()).collect(),
            );
            continue;
        }
        let resolved = hosts_for(&expression)?;
        sets.insert(
            expression,
            resolved.iter().map(|h| h.name.clone()).collect(),
        );
        for host in resolved {
            if !hosts.iter().any(|h| h.name == host.name) {
                hosts.push(host);
            }
        }
    }
    Ok((hosts, sets))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn sampled(host: &Host, free: u32, load: f64, temp: Option<u32>) -> Candidate<'_> {
        let mut sample = crate::telemetry::HostSample {
            host: host.name.clone(),
            reachable: true,
            load: Some([load, load, load]),
            slots: host.slots,
            ..crate::telemetry::HostSample::default()
        };
        if let Some(temp) = temp {
            sample.gpus.push(crate::telemetry::GpuSample {
                index: 0,
                name: "GB10".to_owned(),
                memory_total_mb: None,
                memory_used_mb: None,
                utilization_pct: 0,
                temperature_c: temp,
            });
        }
        Candidate {
            host,
            free,
            sample: Some(sample),
        }
    }

    #[test]
    fn a_preference_breaks_a_tie_and_nothing_else() {
        // Two hosts, equal free slots, one running hotter: `coolest` takes
        // the cooler one, and without it the first by name wins as before.
        let hot = host("a", &["gpu"], 2);
        let cool = host("b", &["gpu"], 2);
        let candidates = vec![
            sampled(&hot, 2, 0.5, Some(70)),
            sampled(&cool, 2, 0.5, Some(40)),
        ];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::Coolest)
            )
            .unwrap()
            .name,
            "b"
        );
        let mut cursor = 0;
        assert_eq!(
            choose(&job(1, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "a"
        );
        // Not a constraint: a tighter host still wins on free slots, however
        // hot it is.
        let tighter = host("c", &["gpu"], 2);
        let with_tighter = vec![
            sampled(&hot, 2, 0.5, Some(70)),
            sampled(&cool, 2, 0.5, Some(40)),
            sampled(&tighter, 1, 0.5, Some(90)),
        ];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &with_tighter,
                &mut cursor,
                Some(Prefer::Coolest)
            )
            .unwrap()
            .name,
            "c"
        );
    }

    #[test]
    fn coolest_on_a_gpu_less_pair_is_least_loaded() {
        let busy = host("a", &[], 2);
        let idle = host("b", &[], 2);
        let candidates = vec![sampled(&busy, 2, 3.0, None), sampled(&idle, 2, 0.1, None)];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::Coolest)
            )
            .unwrap()
            .name,
            "b"
        );
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::LeastLoaded)
            )
            .unwrap()
            .name,
            "b"
        );
    }

    #[test]
    fn fewest_jobs_reads_the_leases_and_needs_no_sample() {
        // Equal free slots but different sizes: the four-slot host with two
        // free runs two jobs, the two-slot host with two free runs none.
        let big = host("a", &[], 4);
        let small = host("b", &[], 2);
        let candidates = vec![Candidate::new(&big, 2), Candidate::new(&small, 2)];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::FewestJobs)
            )
            .unwrap()
            .name,
            "b"
        );
        // A host without a sample is still a candidate and sorts last.
        let mut cursor = 0;
        let mixed = vec![Candidate::new(&big, 2), sampled(&small, 2, 5.0, None)];
        assert_eq!(
            choose(&job(1, &[]), &mixed, &mut cursor, Some(Prefer::LeastLoaded))
                .unwrap()
                .name,
            "b"
        );
    }

    #[test]
    fn a_job_s_own_host_set_narrows_the_candidates() {
        // `[job] on` is a per-job override that `expand` resolves onto every
        // planned job, and that placement ignored — so a job saying
        // `on = "edge"` went wherever the *manifest's* set allowed. An existing
        // test asserted the override was carried; nothing acted on it.
        //
        // The filter is applied to the candidate list before `choose` sees it,
        // which is why this exercises the same shape `place_round` builds.
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let room = [Candidate::new(&a, 4), Candidate::new(&b, 4)];
        let job = PlannedJob {
            index: 0,
            axes: BTreeMap::new(),
            slots: 1,
            require: Vec::new(),
            on: "b".to_owned(),
        };

        let allowed: std::collections::BTreeSet<String> = ["b".to_owned()].into_iter().collect();
        let eligible: Vec<Candidate<'_>> = room
            .iter()
            .filter(|c| allowed.contains(&c.host.name))
            .cloned()
            .collect();
        let mut cursor = 0;
        assert_eq!(
            choose(&job, &eligible, &mut cursor, None).map(|h| h.name.as_str()),
            Some("b"),
            "the job went outside its own host set"
        );

        // And a set that matches nothing leaves nothing to choose, rather than
        // silently falling back to the wider list.
        let none: Vec<Candidate<'_>> = room
            .iter()
            .filter(|c| c.host.name == "nowhere")
            .cloned()
            .collect();
        assert!(choose(&job, &none, &mut cursor, None).is_none());
    }

    /// A transport where every exec takes the same, deliberately long time.
    ///
    /// It answers nothing useful — the point is the clock, not the content.
    struct Slow {
        delay: std::time::Duration,
    }

    impl crate::transport::Transport for Slow {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            let delay = self.delay;
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                Err(crate::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "slow and then silent".to_owned(),
                })
            })
        }
    }

    #[tokio::test]
    async fn a_capacity_read_costs_one_slow_host_and_not_all_of_them() {
        // The drain's own reads used to be serial, so a round cost the sum of
        // every host's latency — and on a fleet with a machine down, that is a
        // full `connect_timeout` per host per round. Eight hosts at 200 ms is
        // 1.6 s serially and one 200 ms wait with a bound of eight.
        let transport = Slow {
            delay: std::time::Duration::from_millis(200),
        };
        let client = JobClient::new(&transport);
        let hosts: Vec<Host> = (0..8).map(|n| host(&format!("h{n}"), &[], 1)).collect();

        let started = std::time::Instant::now();
        let candidates = read_capacity(&client, &hosts).await;
        let elapsed = started.elapsed();

        // Nothing answered, so nothing is a candidate — an unreachable host is
        // not an error here, it is simply not somewhere to place work.
        assert!(candidates.is_empty());
        assert!(
            elapsed < std::time::Duration::from_millis(900),
            "the reads were serial: {elapsed:?} for eight hosts at 200 ms"
        );
    }

    fn host(name: &str, tags: &[&str], slots: u32) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            peer_addr: None,
            tags: tags.iter().map(|t| (*t).to_owned()).collect(),
            gpus: 0,
            slots,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    fn job(slots: u32, require: &[&str]) -> PlannedJob {
        PlannedJob {
            index: 0,
            axes: BTreeMap::new(),
            slots,
            require: require.iter().map(|t| (*t).to_owned()).collect(),
            on: "@all".to_owned(),
        }
    }

    #[test]
    fn placement_fills_the_tightest_host_that_still_fits() {
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let candidates = vec![Candidate::new(&a, 4), Candidate::new(&b, 1)];
        let mut cursor = 0;
        // Fill-first: `b` has one slot left and the job needs one, so it goes
        // there and `a` stays whole for a job that needs more.
        assert_eq!(
            choose(&job(1, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "b"
        );
    }

    #[test]
    fn a_job_that_does_not_fit_the_tightest_host_goes_to_the_next() {
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let candidates = vec![Candidate::new(&a, 4), Candidate::new(&b, 1)];
        let mut cursor = 0;
        assert_eq!(
            choose(&job(2, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "a"
        );
    }

    #[test]
    fn ties_rotate_so_an_empty_fleet_does_not_pile_onto_one_host() {
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let c = host("c", &[], 4);
        let candidates = vec![
            Candidate::new(&a, 4),
            Candidate::new(&b, 4),
            Candidate::new(&c, 4),
        ];
        let mut cursor = 0;
        let picks: Vec<String> = (0..4)
            .map(|_| {
                choose(&job(1, &[]), &candidates, &mut cursor, None)
                    .unwrap()
                    .name
                    .clone()
            })
            .collect();
        assert_eq!(picks, vec!["a", "b", "c", "a"]);
    }

    #[test]
    fn tag_constraints_exclude_hosts_that_lack_them() {
        let cpu = host("cpu", &[], 4);
        let gpu = host("gpu", &["gpu"], 4);
        let candidates = vec![Candidate::new(&cpu, 4), Candidate::new(&gpu, 4)];
        let mut cursor = 0;
        assert_eq!(
            choose(&job(1, &["gpu"]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "gpu"
        );
        assert!(choose(&job(1, &["aarch64"]), &candidates, &mut cursor, None).is_none());
    }

    #[test]
    fn a_full_fleet_places_nothing_rather_than_overcommitting() {
        let a = host("a", &[], 1);
        let candidates = vec![Candidate::new(&a, 0)];
        let mut cursor = 0;
        assert!(choose(&job(1, &[]), &candidates, &mut cursor, None).is_none());
    }

    #[test]
    fn a_zero_slot_tenant_fits_a_full_host() {
        // A coordinator occupies no slot, so a full GPU host is still a
        // legitimate home for it (the CPU tenants).
        let a = host("a", &[], 1);
        let candidates = vec![Candidate::new(&a, 0)];
        let mut cursor = 0;
        assert_eq!(
            choose(&job(0, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "a"
        );
    }

    #[test]
    fn the_order_does_not_depend_on_inventory_iteration_order() {
        // `--plan` has to print the same placement twice, or it is not a plan.
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let forward = vec![Candidate::new(&a, 2), Candidate::new(&b, 2)];
        let backward = vec![Candidate::new(&b, 2), Candidate::new(&a, 2)];
        let mut one = 0;
        let mut two = 0;
        assert_eq!(
            choose(&job(1, &[]), &forward, &mut one, None).unwrap().name,
            choose(&job(1, &[]), &backward, &mut two, None)
                .unwrap()
                .name
        );
    }

    #[test]
    fn a_drain_report_counts_success_and_failure_separately() {
        let outcome = |status| JobOutcome {
            index: 0,
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            host: "a".to_owned(),
            tag: None,
            status,
            slots: 1,
            placed_at_unix_ms: 0,
        };
        let report = DrainReport {
            finished: vec![
                outcome(JobStatus::Exited(0)),
                outcome(JobStatus::Exited(1)),
                outcome(JobStatus::Killed),
                outcome(JobStatus::Lost),
            ],
            ..DrainReport::default()
        };
        assert_eq!(report.succeeded(), 1);
        assert_eq!(report.failed(), 3);
    }
}
