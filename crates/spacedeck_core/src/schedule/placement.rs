//! Host admission and choice: policy filters, fit, preferences and the capacity
//! reads that feed them.

use std::collections::BTreeMap;

use crate::inventory::{Host, IdentityMismatch};
use crate::jobs::{JobClient, JobClientError};
use crate::manifest::{PlacementPolicy, PlannedJob, Prefer};

use super::{Candidate, Exclusion, PlacementScope};

#[cfg(doc)]
use super::DrainOptions;
#[cfg(doc)]
use super::drain_loop::drain;
use crate::gang::{Admission, GangPlan};
#[cfg(doc)]
use crate::manifest::Manifest;
use crate::placement_read::Read;
use crate::telemetry::{HostSample, Sampler};
use crate::{fanout, hostset};
use jiff::Timestamp;
use std::collections::BTreeSet;

/// Outcome of filtering placement candidates against a policy.
#[derive(Debug, Clone)]
pub struct AdmissionResult<'a> {
    /// Candidates that passed every policy check.
    pub admitted: Vec<Candidate<'a>>,
    /// Candidates kept out by the policy, with reasons.
    pub excluded: Vec<Exclusion>,
}

/// Hosts partitioned by window and weekday reservations.
#[derive(Debug, Clone)]
pub struct ReservationSplit {
    /// Hosts eligible to take work.
    pub kept: Vec<Host>,
    /// Hosts kept out by a reservation or window, with reasons.
    pub excluded: Vec<Exclusion>,
}

/// Results of a checked placement read across hosts.
#[derive(Debug)]
pub struct CheckedPlacementRead<'a> {
    /// Hosts that answered with a free-slot reading.
    pub room: Vec<Candidate<'a>>,
    /// Hosts whose probe contradicted their identity expectation.
    pub refused: Vec<IdentityRefusal>,
}

/// Filters candidates by required disk and interactive-session evidence.
///
/// An inactive policy preserves every candidate, including missing telemetry.
/// Required unknown evidence fails closed; probe and configured users are exempt.
#[must_use]
pub fn admit<'a>(
    candidates: &[Candidate<'a>],
    policy: &PlacementPolicy,
    host_user: impl Fn(&Host) -> Option<&str>,
) -> AdmissionResult<'a> {
    let mut admitted = Vec::new();
    let mut excluded = Vec::new();
    for candidate in candidates {
        let reason = if policy.is_active() {
            admission_reason(candidate, policy, host_user(candidate.host))
        } else {
            None
        };
        if let Some(reason) = reason {
            excluded.push(Exclusion {
                host: candidate.host.name.clone(),
                reason,
            });
        } else {
            admitted.push(candidate.clone());
        }
    }
    AdmissionResult { admitted, excluded }
}

fn admission_reason(
    candidate: &Candidate<'_>,
    policy: &PlacementPolicy,
    user: Option<&str>,
) -> Option<String> {
    let Some(sample) = candidate.sample.as_ref().filter(|s| s.reachable) else {
        return Some("no telemetry sample".to_owned());
    };
    if let Some(floor) = policy.min_disk_kib {
        if let Some(error) = sample.disk_path_errors.first() {
            return Some(format!("free disk unknown: {error}"));
        }
        // Every filesystem the job needs must clear the floor; a
        // reader that measured no job path leaves only the HOME figure.
        if let Some(disk) = sample
            .disk_paths
            .iter()
            .find(|disk| disk.available_kb < floor)
        {
            return Some(format!(
                "free disk {} KiB below {floor} KiB on {:?}",
                disk.available_kb, disk.path
            ));
        }
        if sample.disk_paths.is_empty() {
            let Some(avail) = sample.disk_available_kb else {
                return Some("free disk unknown".to_owned());
            };
            if avail < floor {
                return Some(format!("free disk {avail} KiB below {floor} KiB"));
            }
        }
    }
    if let Some(unattended) = &policy.unattended {
        if let Some(error) = &sample.sessions_error {
            return Some(error.clone());
        }
        if sample.probe_user.is_none() {
            return Some("session telemetry unknown".to_owned());
        }
        for session in &sample.sessions {
            if Some(session.user.as_str()) != sample.probe_user.as_deref()
                && Some(session.user.as_str()) != user
                && (unattended.idle_hours == 0
                    || !session.idle.at_least_hours(unattended.idle_hours))
            {
                return Some(format!(
                    "session {} on {} idle {}",
                    session.user, session.line, session.idle
                ));
            }
        }
    }
    None
}

/// Why the host's own `window` keeps new work off `host` at `now`, or `None`
/// when it has none or the window is open.
///
/// No host-set expression overrides it, an exact name included. A window
/// this system cannot judge, such as one in a timezone it cannot load,
/// fails closed. The client clock decides, with no target read.
#[must_use]
pub fn window_reason(host: &Host, now: Timestamp) -> Option<String> {
    let window = host.window.as_ref()?;
    match window.contains(now) {
        Ok(true) => None,
        Ok(false) => Some(format!(
            "host window {}; nothing new starts here until it opens",
            window
                .verdict(now)
                .unwrap_or_else(|error| error.to_string())
        )),
        Err(error) => Some(format!(
            "host window unusable, so the host is closed: {error}"
        )),
    }
}

/// The refusal for a face that runs on exactly the hosts it resolved, with
/// no set-aside, when any of them is outside its own window now:
/// the TUI run view and `workflow submit`. Every such host is named, and
/// faces answer it with the code `no_eligible_host`.
#[must_use]
pub fn window_refusal_now(hosts: &[Host]) -> Option<String> {
    window_refusal(hosts, Timestamp::now())
}

/// [`window_refusal_now`] at `now`.
#[must_use]
pub fn window_refusal(hosts: &[Host], now: Timestamp) -> Option<String> {
    let closed: Vec<String> = hosts
        .iter()
        .filter_map(|host| {
            window_reason(host, now).map(|reason| format!("{}: {reason}", host.name))
        })
        .collect();
    (!closed.is_empty()).then(|| {
        format!(
            "outside the host window now, so nothing ran ({})",
            closed.join("; ")
        )
    })
}

/// Why the host's window or weekday reservation keeps
/// `host` from work that `expression` reaches at `now`, or `None` when it
/// may take that work.
///
/// The window comes first and binds every expression. Past it, a host
/// without a reservation may take the work; so may one the expression names
/// exactly ([`crate::hostset::named_exactly`]) and one whose reserved days
/// include the local weekday in its timezone. A timezone this system cannot
/// load fails closed. The client clock decides, with no target read, so the
/// same answer holds whether or not a placement policy is set.
#[must_use]
pub fn reservation_reason(host: &Host, expression: &str, now: Timestamp) -> Option<String> {
    if let Some(reason) = window_reason(host, now) {
        return Some(reason);
    }
    let reservation = host.reserve.as_ref()?;
    if hostset::named_exactly(expression).contains(&host.name) {
        return None;
    }
    match reservation.is_open_at(now) {
        Ok(true) => None,
        Ok(false) => Some(format!(
            "reserved for {}; name the host to use it",
            reservation.describe()
        )),
        Err(error) => Some(format!(
            "reservation timezone {:?} unavailable: {error}",
            reservation.tz
        )),
    }
}

/// Whether a gang rank placed on `expression` may use `host` at `now`: the
/// expression reaches it and neither the host's window nor a weekday
/// reservation keeps it out. Gang admission and its `--plan` share
/// this as their constraint.
#[must_use]
pub fn rank_may_use(
    host_sets: &BTreeMap<String, BTreeSet<String>>,
    expression: &str,
    host: &Host,
    now: Timestamp,
) -> bool {
    host_sets
        .get(expression)
        .is_some_and(|names| names.contains(&host.name))
        && reservation_reason(host, expression, now).is_none()
}

/// Whether an admitted gang may start at `now`: every rank's host must be
/// inside its window and outside a weekday reservation, each
/// rank judged against its own `on`, or the manifest's for a rank that sets
/// none, as its admission was ([`rank_may_use`]).
///
/// A gang is all-or-nothing, so one closed rank refuses the whole gang
/// rather than being skipped or placed elsewhere. A rank naming a host
/// outside `hosts` is left to the launcher's validation, which refuses it
/// before any rank starts.
///
/// # Errors
///
/// [`JobClientError::GangHostClosed`] for the first closed rank in admission
/// order.
pub(super) fn gang_may_start(
    hosts: &[Host],
    plan: &GangPlan,
    admission: &Admission,
    now: Timestamp,
) -> Result<(), JobClientError> {
    for assignment in &admission.assignments {
        let Some(host) = hosts.iter().find(|host| host.name == assignment.host) else {
            continue;
        };
        let expression = plan
            .ranks
            .get(usize::try_from(assignment.rank).unwrap_or(usize::MAX))
            .and_then(|rank| rank.on.as_deref())
            .unwrap_or(&plan.on);
        if let Some(reason) = reservation_reason(host, expression, now) {
            return Err(JobClientError::GangHostClosed {
                rank: assignment.rank,
                host: host.name.clone(),
                reason,
            });
        }
    }
    Ok(())
}

/// Splits `hosts`, resolved from `expression`, into the hosts that may take
/// work at `now` and an exclusion for each one its window or a
/// weekday reservation keeps out, both in their original order.
#[must_use]
pub fn split_by_reservation(
    hosts: Vec<Host>,
    expression: &str,
    now: Timestamp,
) -> ReservationSplit {
    let mut kept = Vec::with_capacity(hosts.len());
    let mut excluded = Vec::new();
    for host in hosts {
        match reservation_reason(&host, expression, now) {
            Some(reason) => excluded.push(Exclusion {
                host: host.name.clone(),
                reason,
            }),
            None => kept.push(host),
        }
    }
    ReservationSplit { kept, excluded }
}

/// [`split_by_reservation`] on the client clock now, for a face that runs a
/// command at once — `run` on every face.
#[must_use]
pub fn split_by_reservation_now(hosts: Vec<Host>, expression: &str) -> ReservationSplit {
    split_by_reservation(hosts, expression, Timestamp::now())
}

/// The refusal sentence when [`split_by_reservation`] left nothing of what
/// `expression` reached: every face says the same thing, with the code
/// `no_eligible_host`.
#[must_use]
pub fn reserved_refusal(expression: &str, excluded: &[Exclusion]) -> String {
    let reasons = excluded
        .iter()
        .map(|e| format!("{}: {}", e.host, e.reason))
        .collect::<Vec<_>>()
        .join("; ");
    format!(
        "every host {expression:?} reaches is closed or reserved now, so nothing ran ({reasons})"
    )
}

/// Why [`choose`] cannot place `job` on an admitted candidate right now, or
/// `None` when it can: a required tag the host lacks, else too few free
/// slots. `choose` filters on exactly this, so `--plan` can name the reason
/// for every admitted host a job's ranking leaves out.
#[must_use]
pub fn no_room(job: &PlannedJob, candidate: &Candidate<'_>) -> Option<String> {
    if let Some(tag) = job
        .require
        .iter()
        .find(|tag| !candidate.host.tags.iter().any(|t| t == *tag))
    {
        return Some(format!("lacks required tag {tag:?}"));
    }
    (candidate.free < job.slots).then(|| {
        format!(
            "{} free slot(s), the job needs {}",
            candidate.free, job.slots
        )
    })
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
/// `fewest-jobs` the fewest leased slots, and `most-disk` the most available
/// disk space. A host without the figure sorts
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
        .filter(|(_, candidate)| no_room(job, candidate).is_none())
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
            Prefer::MostDisk => candidates[i]
                .sample
                .as_ref()
                .and_then(HostSample::required_disk_available_kb)
                .map_or((true, 0), |disk| (false, u64::MAX - disk)),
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

/// Reads free capacity from every host, skipping the ones that do not answer.
///
/// Context warm-up aside, this costs one exec per host.
pub async fn read_capacity<'a>(client: &JobClient<'_>, hosts: &'a [Host]) -> Vec<Candidate<'a>> {
    read_placement(client, hosts, None, &[]).await
}

/// Reads capacity and optional telemetry in one framed exchange per host.
///
/// Occupancy remains authoritative. An unreachable host or a strict
/// host with free slots and inconclusive GPU evidence sits out.
/// A fresh cached sample omits its target section; recovery stays fresh.
/// `disk_paths` ([`Manifest::placement_disk_paths`]) are measured on every
/// host, with its state root, in the same exchange; their figures stay
/// on the candidates and out of the sampler.
pub async fn read_placement<'a>(
    client: &JobClient<'_>,
    hosts: &'a [Host],
    sampler: Option<&Sampler>,
    disk_paths: &[String],
) -> Vec<Candidate<'a>> {
    read_placement_checked(client, hosts, sampler, disk_paths)
        .await
        .room
}

/// A host placement left out because its capability probe contradicted the
/// inventory's `machine_id` or `hostname` expectation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityRefusal {
    /// Inventory host name.
    pub host: String,
    /// The expectation the probe contradicted.
    pub mismatch: IdentityMismatch,
}

impl IdentityRefusal {
    /// The exclusion `--plan` and a waiting drain report for the host.
    #[must_use]
    pub fn exclusion(&self) -> Exclusion {
        Exclusion {
            host: self.host.clone(),
            reason: format!("not the machine the inventory describes: {}", self.mismatch),
        }
    }

    /// The refusal for a request that resolves to this host alone.
    #[must_use]
    pub fn error(&self) -> JobClientError {
        JobClientError::IdentityMismatch {
            host: self.host.clone(),
            field: self.mismatch.field,
            expected: self.mismatch.expected.clone(),
            probed: self.mismatch.probed.clone(),
        }
    }
}

/// [`read_placement`], also naming every host whose probe contradicted its
/// identity expectation. Such a host is never a candidate; any other
/// host that cannot be read sits out unnamed, as before.
pub async fn read_placement_checked<'a>(
    client: &JobClient<'_>,
    hosts: &'a [Host],
    sampler: Option<&Sampler>,
    disk_paths: &[String],
) -> CheckedPlacementRead<'a> {
    let round = read_placement_round(client, hosts, sampler, disk_paths).await;
    CheckedPlacementRead {
        room: round.room,
        refused: round.refused,
    }
}

/// Everything one placement read found, host by host: the candidates, the
/// identity refusals, and why each other host gave no free-slot reading.
pub(super) struct PlacementRound<'a> {
    /// Hosts that answered with a free-slot count.
    pub(super) room: Vec<Candidate<'a>>,
    /// Hosts whose probe contradicted their identity expectation.
    pub(super) refused: Vec<IdentityRefusal>,
    /// Every other host, with the reason it has no reading.
    pub(super) unread: Vec<Exclusion>,
}

/// [`read_placement_checked`], keeping the reason each unread host sits out
/// for a face that names every host it did not choose.
pub(super) async fn read_placement_round<'a>(
    client: &JobClient<'_>,
    hosts: &'a [Host],
    sampler: Option<&Sampler>,
    disk_paths: &[String],
) -> PlacementRound<'a> {
    let reads: Vec<_> = hosts
        .iter()
        .map(|host| client.placement_read(host, sampler, disk_paths))
        .collect();
    let reads = fanout::buffered(reads, fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut observations = Vec::new();
    let mut round = PlacementRound {
        room: Vec::with_capacity(hosts.len()),
        refused: Vec::new(),
        unread: Vec::new(),
    };
    for (host, read) in hosts.iter().zip(reads) {
        let read = match read {
            Ok(read) => read,
            Err(JobClientError::IdentityMismatch {
                host,
                field,
                expected,
                probed,
            }) => {
                round.refused.push(IdentityRefusal {
                    host,
                    mismatch: IdentityMismatch {
                        field,
                        expected,
                        probed,
                    },
                });
                continue;
            }
            Err(error) => {
                round.unread.push(Exclusion {
                    host: host.name.clone(),
                    reason: format!("no placement reading: {error}"),
                });
                continue;
            }
        };
        let Read { free, sample } = read;
        if let Some(sample) = &sample {
            let mut observed = sample.clone();
            observed.disk_paths.clear();
            observed.disk_path_errors.clear();
            observations.push(observed);
        }
        if let Some(free) = free {
            let mut candidate = Candidate::new(host, free);
            candidate.sample = sample;
            round.room.push(candidate);
        } else {
            round.unread.push(Exclusion {
                host: host.name.clone(),
                reason: "no free-slot reading: the host did not answer the placement read, \
                         or its GPU occupancy was inconclusive"
                    .to_owned(),
            });
        }
    }
    if let Some(sampler) = sampler {
        sampler.record_summary(&observations).await;
    }
    round
}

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
    let mut sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut hosts = manifest_hosts.to_vec();

    for expression in planned.iter().map(|job| job.on.clone()) {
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
    Ok(PlacementScope {
        hosts,
        host_sets: sets,
    })
}
