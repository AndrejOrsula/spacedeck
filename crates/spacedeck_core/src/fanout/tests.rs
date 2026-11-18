use crate::inventory::Host;
use std::collections::BTreeMap;
use std::iter;
use std::sync::Mutex;
use std::time::Duration;
use tokio::{task, time};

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
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

// The order of the answers is the order of the hosts, which is what lets
// this replace a serial loop without changing any output.
#[tokio::test]
async fn results_keep_the_hosts_order_however_they_answer() {
    let hosts: Vec<Host> = ["a", "b", "c", "d"].into_iter().map(host).collect();
    let got: Vec<String> = super::for_each_host(&hosts, 4, |h| {
        let name = h.name.clone();
        async move {
            // Later hosts finish first, so a fan-out that reported in
            // completion order would come back reversed.
            let delay = 4 - u64::from(name.as_bytes()[0].saturating_sub(b'a'));
            time::sleep(Duration::from_millis(delay * 10)).await;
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
    let got = super::for_each_host(&hosts, 3, |_| async {
        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(now, Ordering::SeqCst);
        for _ in 0..10 {
            task::yield_now().await;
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
    let got: Vec<usize> = super::for_each_host(&hosts, 0, |_| async { 1 }).await;
    assert_eq!(got, vec![1, 1]);
}

#[test]
fn host_runs_group_by_first_appearance_and_keep_each_hosts_order() {
    let runs = super::host_runs([
        ("b", "1"),
        ("a", "2"),
        ("b", "3"),
        ("c", "4"),
        ("a", "5"),
        ("b", "6"),
    ]);
    assert_eq!(runs, vec![vec![0, 2, 5], vec![1, 4], vec![3]]);
    assert!(super::host_runs(iter::empty()).is_empty());
}

// Two inventory names for one address find the same job in a shared
// state root; asking both at once would race on its control files.
#[test]
fn host_runs_keep_one_job_found_under_two_names_in_one_run() {
    let runs = super::host_runs([("a", "x"), ("b", "y"), ("alias", "x"), ("c", "z")]);
    assert_eq!(runs, vec![vec![0, 2], vec![1], vec![3]]);
    // A later item can link two runs already apart; they become one,
    // still in the items' order.
    let runs = super::host_runs([("a", "1"), ("b", "2"), ("c", "3"), ("a", "2")]);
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
    let per_host = Mutex::new(BTreeMap::<&str, usize>::new());
    let per_host_peak = AtomicUsize::new(0);
    let mut runs = Vec::new();
    for run in super::host_runs(items.iter().copied().zip(jobs)) {
        let (active, peak, per_host, per_host_peak) = (&active, &peak, &per_host, &per_host_peak);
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
                    task::yield_now().await;
                }
                *per_host.lock().unwrap().get_mut(host).unwrap() -= 1;
                active.fetch_sub(1, Ordering::SeqCst);
                answers.push((index, format!("{host}{index}")));
            }
            answers
        });
    }
    let got = super::in_given_order(super::buffered(runs, 8).await);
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
