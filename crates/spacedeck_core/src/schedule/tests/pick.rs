//! `run --pick`'s selector: reservation, window, identity, admission
//! and a free slot, then the matrix choice.

use super::{host, sampled};
use crate::inventory::Host;
use crate::job::JobId;
use crate::jobs::JobClient;
use crate::manifest::{PlacementPolicy, Prefer, Unattended, Window};
use crate::schedule::model::Exclusion;
use crate::schedule::pick::PickOptions;

/// A transport that answers nothing and counts how often it was asked.
struct Unreachable(std::sync::atomic::AtomicUsize);

impl crate::transport::Transport for Unreachable {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        Box::pin(async move {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(crate::transport::TransportError::Unreachable {
                host: host.name.clone(),
                message: "no route".to_owned(),
            })
        })
    }
}

fn night() -> Window {
    Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    }
}

/// 13:00 on Friday 2026-10-23 in Paris.
fn friday_noon() -> jiff::Timestamp {
    "2026-10-23T11:00Z".parse().unwrap()
}

/// 23:30 on Friday 2026-10-23 in Paris.
fn friday_night() -> jiff::Timestamp {
    "2026-10-23T21:30Z".parse().unwrap()
}

fn weekend(mut target: Host) -> Host {
    target.reserve = Some(crate::inventory::Reservation {
        tz: "Europe/Paris".to_owned(),
        days: vec![
            crate::inventory::Weekday::Sat,
            crate::inventory::Weekday::Sun,
        ],
    });
    target
}

fn reasons(excluded: &[Exclusion]) -> Vec<(&str, &str)> {
    excluded
        .iter()
        .map(|e| (e.host.as_str(), e.reason.as_str()))
        .collect()
}

#[test]
fn a_reservation_excludes_a_broad_pick_and_yields_to_the_host_s_name() {
    let hosts = [host("a", &[], 1), weekend(host("ops", &[], 1))];
    let (open, excluded) = crate::schedule::pick::open_hosts(&hosts, "@all", None, friday_noon());
    assert_eq!(
        open.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
        ["a"]
    );
    assert_eq!(excluded.len(), 1);
    assert_eq!(excluded[0].host, "ops");
    assert!(
        excluded[0].reason.contains("reserved"),
        "{}",
        excluded[0].reason
    );

    let (open, excluded) =
        crate::schedule::pick::open_hosts(&hosts[1..], "ops", None, friday_noon());
    assert_eq!(open.len(), 1, "the host's own name is the explicit request");
    assert!(excluded.is_empty());
}

#[test]
fn a_closed_window_excludes_every_host_it_did_not_already_exclude() {
    let hosts = [host("a", &[], 1), weekend(host("ops", &[], 1))];
    let (open, excluded) =
        crate::schedule::pick::open_hosts(&hosts, "@all", Some(&night()), friday_noon());
    assert!(open.is_empty());
    let excluded = reasons(&excluded);
    assert_eq!(excluded.len(), 2);
    assert!(excluded[0].0 == "ops" && excluded[0].1.contains("reserved"));
    assert_eq!(excluded[1].0, "a");
    assert!(
        excluded[1]
            .1
            .starts_with("outside the placement window: closed — Europe/Paris 13:00"),
        "{}",
        excluded[1].1
    );

    let (open, excluded) =
        crate::schedule::pick::open_hosts(&hosts, "@all", Some(&night()), friday_night());
    assert_eq!(
        open.len(),
        1,
        "inside the window only the reservation holds"
    );
    assert_eq!(excluded.len(), 1);
}

#[test]
fn admission_and_a_free_slot_decide_and_each_refusal_is_named() {
    use crate::telemetry::{SessionIdle, SessionSample};

    let (a, b, c, d) = (
        host("a", &[], 2),
        host("b", &[], 2),
        host("c", &[], 2),
        host("d", &[], 2),
    );
    let mut room = vec![
        sampled(&a, 2, 0.0, None),
        sampled(&b, 2, 0.0, None),
        sampled(&c, 0, 0.0, None),
        sampled(&d, 2, 0.0, None),
    ];
    for (candidate, disk) in room.iter_mut().zip([800, 300, 900, 600]) {
        let sample = candidate.sample.as_mut().unwrap();
        sample.disk_available_kb = Some(disk);
        sample.probe_user = Some("probe".to_owned());
    }
    room[3]
        .sample
        .as_mut()
        .unwrap()
        .sessions
        .push(SessionSample {
            user: "visitor".to_owned(),
            line: "pts/0".to_owned(),
            idle: SessionIdle::Active,
        });
    let options = PickOptions {
        policy: PlacementPolicy {
            min_disk_kib: Some(500),
            unattended: Some(Unattended { idle_hours: 8 }),
        },
        prefer: Some(Prefer::MostDisk),
        ..PickOptions::default()
    };

    let (chosen, excluded) = crate::schedule::pick::choose_one(&room, &options, "@all", true);
    assert_eq!(chosen.as_deref(), Some("a"));
    assert_eq!(
        reasons(&excluded),
        [
            ("b", "free disk 300 KiB below 500 KiB"),
            ("d", "session visitor on pts/0 idle ."),
            ("c", "0 free slot(s), the job needs 1"),
        ]
    );

    // Without a sampler an active policy has no evidence for anyone.
    let (chosen, excluded) = crate::schedule::pick::choose_one(&room, &options, "@all", false);
    assert_eq!(chosen, None);
    assert!(excluded.iter().all(|e| e.reason == "no sampler attached"));
    assert_eq!(excluded.len(), 4);
}

#[test]
fn the_choice_is_fill_first_then_the_preference_then_the_name() {
    let (a, b, c) = (host("a", &[], 4), host("b", &[], 4), host("c", &[], 4));
    let mut room = vec![
        sampled(&c, 3, 0.5, None),
        sampled(&b, 3, 0.1, None),
        sampled(&a, 4, 0.0, None),
    ];
    let plain = PickOptions::default();
    for _ in 0..3 {
        // No cursor carries over: the same room gives the same host.
        assert_eq!(
            crate::schedule::pick::choose_one(&room, &plain, "@all", false)
                .0
                .as_deref(),
            Some("b")
        );
    }
    let least_loaded = PickOptions {
        prefer: Some(Prefer::LeastLoaded),
        ..PickOptions::default()
    };
    room[0].sample.as_mut().unwrap().load = Some([0.0; 3]);
    assert_eq!(
        crate::schedule::pick::choose_one(&room, &least_loaded, "@all", true)
            .0
            .as_deref(),
        Some("c")
    );
    room.truncate(0);
    assert_eq!(
        crate::schedule::pick::choose_one(&room, &plain, "@all", false),
        (None, Vec::new())
    );
}

#[tokio::test]
async fn a_closed_window_contacts_no_host() {
    let transport = Unreachable(std::sync::atomic::AtomicUsize::new(0));
    let client = JobClient::new(&transport);
    let hosts = [host("a", &[], 1), host("b", &[], 1)];
    let options = PickOptions {
        window: Some(night()),
        ..PickOptions::default()
    };
    let pick =
        crate::schedule::pick::pick_host(&client, &hosts, "@all", &options, None, friday_noon())
            .await;
    assert_eq!(pick.chosen, None);
    assert_eq!(pick.excluded.len(), 2);
    assert_eq!(transport.0.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert!(
        pick.refusal("@all")
            .starts_with("no host \"@all\" reaches is admitted now, so nothing ran (a: outside"),
        "{}",
        pick.refusal("@all")
    );
}

#[tokio::test]
async fn an_unreachable_host_is_named_with_the_transport_s_reason() {
    let transport = Unreachable(std::sync::atomic::AtomicUsize::new(0));
    let client = JobClient::new(&transport);
    let hosts = [host("a", &[], 1)];
    let pick = crate::schedule::pick::pick_host(
        &client,
        &hosts,
        "a",
        &PickOptions::default(),
        None,
        friday_noon(),
    )
    .await;
    assert_eq!(pick.chosen, None);
    assert_eq!(pick.excluded.len(), 1);
    assert!(
        pick.excluded[0]
            .reason
            .starts_with("no placement reading: could not reach a: no route"),
        "{}",
        pick.excluded[0].reason
    );
}

/// The pinned impostor is excluded with its mismatch and the honest host,
/// read through a real local placement exchange, is chosen.
#[cfg(unix)]
#[tokio::test]
async fn an_impostor_is_excluded_and_an_honest_host_is_chosen() {
    fn scratch(name: &str) -> (Host, std::path::PathBuf) {
        let root = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-pick-{name}-{}", JobId::mint()));
        std::fs::create_dir(&root).unwrap();
        let mut target = host(name, &[], 1);
        target.state_root = Some(root.to_string_lossy().into_owned());
        (target, root)
    }
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let (mut impostor, impostor_root) = scratch("p1");
    impostor.identity = Some(crate::inventory::ExpectedIdentity {
        machine_id: Some("00000000000000000000000000000000".to_owned()),
        hostname: None,
    });
    let (honest, honest_root) = scratch("p2");
    let hosts = [impostor, honest];

    let pick = Box::pin(crate::schedule::pick::pick_host(
        &client,
        &hosts,
        "@all",
        &PickOptions::default(),
        None,
        jiff::Timestamp::now(),
    ))
    .await;
    assert_eq!(pick.chosen.as_deref(), Some("p2"));
    assert_eq!(pick.excluded.len(), 1);
    assert_eq!(pick.excluded[0].host, "p1");
    assert!(
        pick.excluded[0]
            .reason
            .starts_with("not the machine the inventory describes: machine_id expected"),
        "{}",
        pick.excluded[0].reason
    );
    std::fs::remove_dir_all(impostor_root).unwrap();
    std::fs::remove_dir_all(honest_root).unwrap();
}
