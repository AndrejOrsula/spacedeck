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

    #[tokio::test]
    async fn a_zero_bound_still_makes_progress() {
        let hosts = vec![host("a"), host("b")];
        let got: Vec<usize> = for_each_host(&hosts, 0, |_| async { 1 }).await;
        assert_eq!(got, vec![1, 1]);
    }
}
