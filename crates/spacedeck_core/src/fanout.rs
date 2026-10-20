//! Asking every host at once, rather than one after another.
//!
//! The job and session verbs used to walk their host list serially. That is
//! invisible on a laptop and linear on a fleet, and a host that is switched off
//! puts its whole `connect_timeout` in series with everything else: `jobs` over
//! six machines with one down took 5.8s where the fan-out takes 1.07s.
//!
//! This lived in the CLI, which is why fixing it there fixed only there. The
//! same loop was still in the server, and `GET /api/v1/jobs` — the endpoint
//! both cockpits read — took 16.98s against a fleet with sixteen hosts down,
//! where `spacedeck jobs` answered the same question in 1.02s. A helper that
//! only one face can reach is a fix only one face gets.

use crate::inventory::Host;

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
    Fut: std::future::Future<Output = T>,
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
    Fut: std::future::Future<Output = T>,
{
    use futures::stream::StreamExt as _;

    futures::stream::iter(futures)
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
mod tests {
    use super::*;

    fn host(name: &str) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    // The order of the answers is the order of the hosts, which is what lets
    // this replace a serial loop without changing any output.
    #[tokio::test]
    async fn results_keep_the_hosts_order_however_they_answer() {
        let hosts: Vec<Host> = ["a", "b", "c", "d"].into_iter().map(host).collect();
        let got: Vec<String> = for_each_host(&hosts, 4, |h| {
            let name = h.name.clone();
            async move {
                // Later hosts finish first, so a fan-out that reported in
                // completion order would come back reversed.
                let delay = 4 - u64::from(name.as_bytes()[0].saturating_sub(b'a'));
                tokio::time::sleep(std::time::Duration::from_millis(delay * 10)).await;
                name
            }
        })
        .await;
        assert_eq!(got, vec!["a", "b", "c", "d"]);
    }

    // The bound is what keeps a fleet-wide sweep from opening one SSH session
    // per host at once, and the order test above passes just as well without
    // it. No clock: every task stays in flight for the same ten yields, and
    // the fan-out polls its tasks within one task, so the peak is exact
    // whatever the scheduler does.
    #[tokio::test]
    async fn no_more_hosts_are_in_flight_than_the_bound() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let hosts: Vec<Host> = (0..8).map(|i| host(&format!("h{i}"))).collect();
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let got = for_each_host(&hosts, 3, |_| async {
            let now = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            active.fetch_sub(1, Ordering::SeqCst);
        })
        .await;
        assert_eq!(got.len(), 8);
        // Exactly the bound: more would break it, and fewer would mean the
        // hosts were never all three in flight at once.
        assert_eq!(peak.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_zero_bound_still_makes_progress() {
        let hosts = vec![host("a"), host("b")];
        let got: Vec<usize> = for_each_host(&hosts, 0, |_| async { 1 }).await;
        assert_eq!(got, vec![1, 1]);
    }

    #[test]
    fn host_runs_group_by_first_appearance_and_keep_each_hosts_order() {
        let runs = host_runs([
            ("b", "1"),
            ("a", "2"),
            ("b", "3"),
            ("c", "4"),
            ("a", "5"),
            ("b", "6"),
        ]);
        assert_eq!(runs, vec![vec![0, 2, 5], vec![1, 4], vec![3]]);
        assert!(host_runs(std::iter::empty()).is_empty());
    }

    // Two inventory names for one address find the same job in a shared
    // state root; asking both at once would race on its control files.
    #[test]
    fn host_runs_keep_one_job_found_under_two_names_in_one_run() {
        let runs = host_runs([("a", "x"), ("b", "y"), ("alias", "x"), ("c", "z")]);
        assert_eq!(runs, vec![vec![0, 2], vec![1], vec![3]]);
        // A later item can link two runs already apart; they become one,
        // still in the items' order.
        let runs = host_runs([("a", "1"), ("b", "2"), ("c", "3"), ("a", "2")]);
        assert_eq!(runs, vec![vec![0, 1, 3], vec![2]]);
    }

    // Hosts answer at once, one host's items one after another, and the
    // answers come back in the order the items were given. No clock: the
    // in-flight counts are exact because `buffered` polls within one task.
    #[tokio::test]
    async fn host_runs_run_hosts_at_once_and_each_host_in_series() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let items = ["a", "b", "a", "c", "b", "a"];
        let jobs = ["0", "1", "2", "3", "4", "5"];
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let per_host = std::sync::Mutex::new(std::collections::BTreeMap::<&str, usize>::new());
        let per_host_peak = AtomicUsize::new(0);
        let mut runs = Vec::new();
        for run in host_runs(items.iter().copied().zip(jobs)) {
            let (active, peak, per_host, per_host_peak) =
                (&active, &peak, &per_host, &per_host_peak);
            runs.push(async move {
                let mut answers = Vec::new();
                for index in run {
                    let host = items[index];
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    let on_host = {
                        let mut map = per_host.lock().unwrap();
                        let entry = map.entry(host).or_insert(0);
                        *entry += 1;
                        *entry
                    };
                    per_host_peak.fetch_max(on_host, Ordering::SeqCst);
                    for _ in 0..10 {
                        tokio::task::yield_now().await;
                    }
                    *per_host.lock().unwrap().get_mut(host).unwrap() -= 1;
                    active.fetch_sub(1, Ordering::SeqCst);
                    answers.push((index, format!("{host}{index}")));
                }
                answers
            });
        }
        let got = in_given_order(buffered(runs, 8).await);
        assert_eq!(got, vec!["a0", "b1", "a2", "c3", "b4", "a5"]);
        assert_eq!(
            peak.load(Ordering::SeqCst),
            3,
            "the three hosts are asked at once"
        );
        assert_eq!(
            per_host_peak.load(Ordering::SeqCst),
            1,
            "one host is asked one item at a time"
        );
    }
}
