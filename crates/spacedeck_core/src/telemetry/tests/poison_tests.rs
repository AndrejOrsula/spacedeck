use std::time::Duration;

use super::{CountingTransport, StallingTransport};
use crate::telemetry::Sampler;
use std::sync::atomic;
use std::thread;
use tokio::time;

#[tokio::test]
async fn a_poisoned_single_flight_map_fails_closed_without_a_probe() {
    let sampler = Sampler::new(Duration::from_secs(60));
    let poisoned = thread::scope(|scope| {
        scope
            .spawn(|| {
                let _guard = sampler.in_flight.lock().unwrap();
                panic!("poison telemetry single-flight map");
            })
            .join()
    });
    assert!(poisoned.is_err(), "the joined thread must poison the lock");

    let transport = CountingTransport::default();
    let taken = sampler
        .sample(&transport, &[super::host("alpha", 1, 0)], 1)
        .await;

    assert_eq!(taken.len(), 1);
    assert!(!taken[0].reachable);
    assert_eq!(
        taken[0].error.as_deref(),
        Some("telemetry single-flight map is poisoned")
    );
    assert_eq!(
        transport.probes.load(atomic::Ordering::SeqCst),
        0,
        "a poisoned map must not silently duplicate the probe"
    );
}

#[tokio::test]
async fn a_poisoned_cache_falls_back_to_a_bounded_fresh_probe() {
    let sampler = Sampler::new(Duration::from_secs(60)).with_deadline(Duration::from_millis(200));
    let poisoned = thread::scope(|scope| {
        scope
            .spawn(|| {
                let _guard = sampler.cache.lock().unwrap();
                panic!("poison telemetry cache");
            })
            .join()
    });
    assert!(poisoned.is_err(), "the joined thread must poison the lock");

    let transport = StallingTransport::default();
    let taken = time::timeout(
        Duration::from_secs(1),
        sampler.sample(&transport, &[super::host("stalled", 1, 0)], 1),
    )
    .await
    .expect("a cache miss must still honor the bounded fresh probe");

    assert_eq!(taken.len(), 1);
    assert!(!taken[0].reachable);
    assert!(
        taken[0]
            .error
            .as_deref()
            .is_some_and(|error| error.contains("did not answer within 200ms"))
    );
    assert_eq!(
        transport.probes.load(atomic::Ordering::SeqCst),
        1,
        "a poisoned optional cache must fall back to one fresh probe"
    );
}
