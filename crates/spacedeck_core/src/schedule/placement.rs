//! Host admission and choice: policy filters, fit, preferences and the capacity
//! reads that feed them.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::jobs::JobClient;
use crate::manifest::{PlacementPolicy, PlannedJob, Prefer};

use super::{Candidate, Exclusion, PlacementScope};

#[cfg(doc)]
use super::DrainOptions;
#[cfg(doc)]
use super::drain_loop::drain;
#[cfg(doc)]
use crate::manifest::Manifest;

/// Filters candidates by required disk and interactive-session evidence.
///
/// An inactive policy preserves every candidate, including missing telemetry.
/// Required unknown evidence fails closed; probe and configured users are exempt.
#[must_use]
pub fn admit<'a>(
    candidates: &[Candidate<'a>],
    policy: &PlacementPolicy,
    host_user: impl Fn(&Host) -> Option<&str>,
) -> (Vec<Candidate<'a>>, Vec<Exclusion>) {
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
    (admitted, excluded)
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
                .and_then(crate::telemetry::HostSample::required_disk_available_kb)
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
    sampler: Option<&crate::telemetry::Sampler>,
    disk_paths: &[String],
) -> Vec<Candidate<'a>> {
    let reads: Vec<_> = hosts
        .iter()
        .map(|host| client.placement_read(host, sampler, disk_paths))
        .collect();
    let reads = crate::fanout::buffered(reads, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut observations = Vec::new();
    let mut room = Vec::with_capacity(hosts.len());
    for (host, read) in hosts.iter().zip(reads) {
        if let Some(crate::placement_read::Read { free, sample }) = read {
            if let Some(sample) = &sample {
                let mut observed = sample.clone();
                observed.disk_paths.clear();
                observed.disk_path_errors.clear();
                observations.push(observed);
            }
            if let Some(free) = free {
                let mut candidate = Candidate::new(host, free);
                candidate.sample = sample;
                room.push(candidate);
            }
        }
    }
    if let Some(sampler) = sampler {
        sampler.record_summary(&observations).await;
    }
    room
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
