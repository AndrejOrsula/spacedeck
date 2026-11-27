//! Bounded concurrent operations over hosts, with results kept in input order.

use crate::inventory::Host;
use futures::stream;
use std::future::Future;

/// How many hosts a fan-out keeps in flight when nothing else says.
///
/// The same bound the exec and telemetry sweeps use, because it is the same
/// resource being spent: one SSH session per host in flight.
pub const DEFAULT_PROBE_CONCURRENCY: usize = 32;

/// Runs `task` against every host, with a bound on how many are in flight.
///
/// `buffered` rather than `buffer_unordered`: results come back in the order
/// the hosts were given, whatever order they answered in, so the listing a
/// person reads and the JSON a script parses are unchanged by this.
pub async fn for_each_host<'h, T, Fut>(
    hosts: &'h [Host],
    concurrency: usize,
    task: impl Fn(&'h Host) -> Fut,
) -> Vec<T>
where
    Fut: Future<Output = T>,
{
    buffered(hosts.iter().map(task), concurrency).await
}

/// Awaits `futures` with a bound on how many run at once, in their own order.
///
/// The same fan-out as [`for_each_host`], for a caller whose closure cannot be
/// written to satisfy the higher-ranked bound that one needs — an axum handler,
/// for instance, where the borrow of the client outlives no named lifetime.
pub async fn buffered<T, Fut>(futures: impl IntoIterator<Item = Fut>, concurrency: usize) -> Vec<T>
where
    Fut: Future<Output = T>,
{
    use futures::stream::StreamExt as _;

    stream::iter(futures)
        .buffered(concurrency.max(1))
        .collect()
        .await
}

/// The positions of `(host, job)` items, in runs that may proceed at once.
///
/// For work that may run on several hosts at once but must stay one after
/// another on each: a cancel waits out its grace on the target, so a
/// multi-job cancel asked in series took the sum of every job's wait, and two
/// on one host were never asked at once before this either. Items that share
/// a host share a run, and so do items that share a job: two inventory names
/// for one address can each find the same job in a shared state root, and two
/// cancels of it at once would race on its control files. Runs are ordered by
/// their first item and each run keeps the items' order. The caller runs each
/// run in order inside one future, hands the runs to [`buffered`], and puts
/// the answers back with [`in_given_order`].
pub fn host_runs<'a>(items: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<Vec<usize>> {
    // (hosts, jobs, positions) per run; the counts are a command's targets,
    // so a linear scan per item is cheaper than anything cleverer.
    let mut runs: Vec<(Vec<&'a str>, Vec<&'a str>, Vec<usize>)> = Vec::new();
    for (index, (host, job)) in items.into_iter().enumerate() {
        let mut joined: Option<usize> = None;
        let mut at = 0;
        while at < runs.len() {
            let (hosts, jobs, _) = &runs[at];
            if !(hosts.contains(&host) || jobs.contains(&job)) {
                at += 1;
                continue;
            }
            let Some(into) = joined else {
                joined = Some(at);
                at += 1;
                continue;
            };
            // This item links two runs: the later one joins the earlier.
            let (hosts, jobs, positions) = runs.remove(at);
            let target = &mut runs[into];
            target.0.extend(hosts);
            target.1.extend(jobs);
            target.2.extend(positions);
        }
        match joined {
            Some(into) => {
                let (hosts, jobs, positions) = &mut runs[into];
                hosts.push(host);
                jobs.push(job);
                positions.push(index);
                positions.sort_unstable();
            }
            None => runs.push((vec![host], vec![job], vec![index])),
        }
    }
    runs.into_iter()
        .map(|(_, _, positions)| positions)
        .collect()
}

/// The answers of [`host_runs`] groups, back in the order the items were given.
///
/// Each answer carries the position [`host_runs`] gave it, so a listing reads
/// the same as the serial loop it replaces however the hosts interleaved.
pub fn in_given_order<T>(runs: impl IntoIterator<Item = Vec<(usize, T)>>) -> Vec<T> {
    let mut answers: Vec<(usize, T)> = runs.into_iter().flatten().collect();
    answers.sort_by_key(|(index, _)| *index);
    answers.into_iter().map(|(_, answer)| answer).collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "fanout/tests.rs"]
mod tests;
