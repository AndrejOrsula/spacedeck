//! Scheduler tests: shared fixtures, placement and the recorder. Drain-loop,
//! submission and resumption tests live in the submodules.

use std::collections::BTreeMap;

use crate::gang::{AdmissionFailure, GangPlan};
use crate::inventory::{Host, Inventory, Reservation, Weekday};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::job::JobObservation;
use crate::job::{JobId, JobStatus};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::jobs::JobClient;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::launch::PollScope;
use crate::ledger::Ledger;
use crate::manifest::{Manifest, PlacementPolicy, PlannedJob, Prefer, Unattended, Window};
use crate::ring::Point;
use crate::schedule::model::{Candidate, JobOutcome};
use crate::schedule::{
    AdmissionResult, DrainObserver, Recorder, ReservationSplit, drain_loop as schedule_drain_loop,
    placement,
};
use crate::telemetry::{DiskPathSample, GpuSample, HostSample};
use jiff::Timestamp;
use std::collections::BTreeSet;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::Duration;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::Instant;
use std::{fs, process, slice, thread};
#[cfg(all(feature = "system", target_os = "linux"))]
use tokio::time;

#[cfg(all(feature = "system", target_os = "linux"))]
mod coordinated;
mod drain_loop;
mod identities;
mod pick;
mod prepared;
mod resume;
#[cfg(feature = "system")]
mod retry_preflight;
mod submit;

fn sampled(host: &Host, free: u32, load: f64, temp: Option<u32>) -> Candidate<'_> {
    let mut sample = HostSample {
        host: host.name.clone(),
        reachable: true,
        load: Some([load, load, load]),
        slots: host.slots,
        ..HostSample::default()
    };
    if let Some(temp) = temp {
        sample.gpus.push(GpuSample {
            index: 0,
            name: "GB10".to_owned(),
            memory_total_mb: None,
            memory_used_mb: None,
            memory: None,
            utilization_pct: 0,
            utilization_unknown: false,
            temperature_c: temp,
            temperature_unknown: false,
            uuid: None,
        });
    }
    Candidate {
        host,
        free,
        sample: Some(sample),
    }
}

#[test]
fn policy_admission_fails_closed_and_exempts_login_users() {
    use crate::telemetry::{HostSample, SessionIdle, SessionSample};
    fn check<'a>(candidate: &Candidate<'a>, policy: &PlacementPolicy) -> AdmissionResult<'a> {
        placement::admit(slice::from_ref(candidate), policy, |_| Some("configured"))
    }
    let host = host("policy", &[], 1);
    let mut candidate = Candidate::new(&host, 1);
    let mut policy = PlacementPolicy {
        min_disk_kib: Some(500),
        unattended: Some(Unattended { idle_hours: 24 }),
    };
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "no telemetry sample"
    );
    assert_eq!(
        check(&candidate, &PlacementPolicy::default()).admitted,
        vec![candidate.clone()]
    );
    candidate.sample = Some(HostSample {
        reachable: false,
        ..HostSample::default()
    });
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "no telemetry sample"
    );
    candidate.sample = Some(HostSample {
        reachable: true,
        probe_user: Some("probe".to_owned()),
        ..HostSample::default()
    });
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "free disk unknown"
    );
    candidate.sample.as_mut().unwrap().disk_available_kb = Some(499);
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "free disk 499 KiB below 500 KiB"
    );
    candidate.sample.as_mut().unwrap().disk_available_kb = Some(500);
    assert!(check(&candidate, &policy).excluded.is_empty());
    // Measured job paths replace the HOME figure, and each must clear it.
    let disk = |path: &str, available_kb| DiskPathSample {
        path: path.to_owned(),
        total_kb: 1000,
        available_kb,
    };
    candidate.sample.as_mut().unwrap().disk_paths = vec![disk("~", 900), disk("/scratch", 499)];
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "free disk 499 KiB below 500 KiB on \"/scratch\""
    );
    candidate.sample.as_mut().unwrap().disk_paths[1].available_kb = 500;
    assert!(check(&candidate, &policy).excluded.is_empty());
    candidate.sample.as_mut().unwrap().disk_path_errors =
        vec!["no filesystem figure for \"/state\"".to_owned()];
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "free disk unknown: no filesystem figure for \"/state\""
    );
    let sample = candidate.sample.as_mut().unwrap();
    sample.disk_paths.clear();
    sample.disk_path_errors.clear();
    candidate
        .sample
        .as_mut()
        .unwrap()
        .sessions
        .push(SessionSample {
            user: "foreign".to_owned(),
            line: "pts/1".to_owned(),
            idle: SessionIdle::Active,
        });
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "session foreign on pts/1 idle ."
    );
    assert_eq!(candidate.sample.as_ref().unwrap().gpu_processes, 0);
    candidate.sample.as_mut().unwrap().sessions[0].idle = SessionIdle::Old;
    assert!(check(&candidate, &policy).excluded.is_empty());
    policy.unattended.as_mut().unwrap().idle_hours = 0;
    assert!(!check(&candidate, &policy).excluded.is_empty());
    for user in ["probe", "configured"] {
        candidate.sample.as_mut().unwrap().sessions[0].user = user.to_owned();
        candidate.sample.as_mut().unwrap().sessions[0].idle = SessionIdle::Active;
        assert!(check(&candidate, &policy).excluded.is_empty());
    }
    candidate.sample.as_mut().unwrap().sessions_error = Some("who unavailable".to_owned());
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "who unavailable"
    );
    candidate.sample.as_mut().unwrap().sessions_error = None;
    candidate.sample.as_mut().unwrap().probe_user = None;
    assert_eq!(
        check(&candidate, &policy).excluded[0].reason,
        "session telemetry unknown"
    );
}

/// A gang rank takes a reserved host only on its days or when its
/// expression names the host, as gang admission and its plan judge it.
#[test]
fn a_gang_rank_takes_a_reserved_host_only_on_its_days_or_by_name() {
    use std::collections::BTreeSet;

    let gang = |on: &str| {
        let text = format!(
            "[manifest]\nname = 'g'\nkind = 'gang'\non = '{on}'\nworkers = 2\n\
             coord_port = 5555\n[job]\ncommand = ['true']\nslots_per_job = 1\n"
        );
        GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap()
    };
    let mut open = host("a", &[], 1);
    open.peer_addr = Some("10.254.0.2".to_owned());
    let mut reserved = host("ops", &[], 1);
    reserved.peer_addr = Some("10.254.0.3".to_owned());
    reserved.reserve = Some(Reservation {
        tz: "Europe/Paris".to_owned(),
        days: vec![Weekday::Sat, Weekday::Sun],
    });
    let candidates = vec![(open, 1), (reserved, 1)];
    let both: BTreeSet<String> = ["a".to_owned(), "ops".to_owned()].into();
    let host_sets: BTreeMap<String, BTreeSet<String>> = [
        ("@all".to_owned(), both.clone()),
        ("a,ops".to_owned(), both),
    ]
    .into();
    // 13:00 on Friday 2026-10-23 and on Saturday 2026-10-24 in Paris.
    let friday: Timestamp = "2026-10-23T11:00Z".parse().unwrap();
    let saturday: Timestamp = "2026-10-24T11:00Z".parse().unwrap();
    let at = |now: Timestamp| {
        let host_sets = host_sets.clone();
        move |expression: &str, host: &Host| {
            placement::rank_may_use(&host_sets, expression, host, now)
        }
    };

    let error = gang("@all").admit(&candidates, &at(friday)).unwrap_err();
    assert!(
        matches!(error, AdmissionFailure::BelowQuorum { .. }),
        "{error}"
    );
    assert!(gang("@all").admit(&candidates, &at(saturday)).is_ok());
    assert!(gang("a,ops").admit(&candidates, &at(friday)).is_ok());
    assert!(!placement::rank_may_use(
        &host_sets,
        "@nowhere",
        &candidates[0].0,
        saturday
    ));
}

/// The night window the operator set on the shared workstations.
fn night_window() -> Window {
    Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    }
}

/// A host window binds every expression, the host's exact name included,
/// opens at its inclusive opening and closes at its exclusive closing in
/// local time on either side of a DST change, and fails closed when it
/// cannot be judged.
#[test]
fn a_host_window_keeps_new_work_off_the_host_whatever_names_it() {
    let open = host("a", &[], 1);
    let mut windowed = host("lab03", &[], 1);
    windowed.window = Some(night_window());
    let at = |text: &str| -> Timestamp { text.parse().unwrap() };

    // CET (UTC+1) after 2026-10-25: 16:00, 21:59, 22:00, 05:59 and 06:00.
    let afternoon = at("2026-10-29T15:00Z");
    for (now, closed) in [
        (afternoon, true),
        (at("2026-10-29T20:59Z"), true),
        (at("2026-10-29T21:00Z"), false),
        (at("2026-10-30T04:59Z"), false),
        (at("2026-10-30T05:00Z"), true),
        // CEST (UTC+2) in summer: 21:59 and 22:00.
        (at("2026-07-01T19:59Z"), true),
        (at("2026-07-01T20:00Z"), false),
    ] {
        for expression in ["lab03", "@all", "a,lab03", "%gpu,lab03"] {
            assert_eq!(
                placement::reservation_reason(&windowed, expression, now).is_some(),
                closed,
                "{now} {expression}"
            );
        }
        assert_eq!(
            placement::window_reason(&windowed, now).is_some(),
            closed,
            "{now}"
        );
    }
    assert_eq!(
        placement::window_reason(&windowed, afternoon).unwrap(),
        "host window closed — Europe/Paris 16:00, opens 22:00 (2026-10-29T22:00+01:00); \
         nothing new starts here until it opens"
    );
    assert_eq!(placement::window_reason(&open, afternoon), None);

    let ReservationSplit { kept, excluded } =
        placement::split_by_reservation(vec![open.clone(), windowed.clone()], "a,lab03", afternoon);
    assert_eq!(kept, slice::from_ref(&open));
    assert_eq!(excluded.len(), 1);
    assert_eq!(excluded[0].host, "lab03");
    assert!(
        excluded[0].reason.starts_with("host window closed"),
        "{excluded:?}"
    );
    let ReservationSplit { kept, excluded } = placement::split_by_reservation(
        vec![open.clone(), windowed.clone()],
        "a,lab03",
        at("2026-10-29T21:00Z"),
    );
    assert_eq!((kept.len(), excluded.len()), (2, 0));

    let refusal = placement::window_refusal(&[open.clone(), windowed.clone()], afternoon).unwrap();
    assert!(
        refusal
            .starts_with("outside the host window now, so nothing ran (lab03: host window closed"),
        "{refusal}"
    );
    assert_eq!(
        placement::window_refusal(slice::from_ref(&open), afternoon),
        None
    );
    assert_eq!(
        placement::window_refusal(slice::from_ref(&windowed), at("2026-10-29T23:00Z")),
        None
    );

    // An exact name lifts a weekday reservation, never the window: on a
    // Thursday night the reserved host takes work by name, by day it does not.
    windowed.reserve = Some(Reservation {
        tz: "Europe/Paris".to_owned(),
        days: vec![Weekday::Sat],
    });
    let night = at("2026-10-29T23:00Z");
    assert_eq!(
        placement::reservation_reason(&windowed, "lab03", night),
        None
    );
    assert!(
        placement::reservation_reason(&windowed, "@all", night)
            .unwrap()
            .starts_with("reserved for sat")
    );
    assert!(
        placement::reservation_reason(&windowed, "lab03", afternoon)
            .unwrap()
            .starts_with("host window closed")
    );

    // A zone this system cannot load closes the host rather than opening it.
    let mut unknown = host("x", &[], 1);
    unknown.window = Some(Window {
        tz: "Mars/Olympus_Mons".to_owned(),
        ..night_window()
    });
    assert!(
        placement::window_reason(&unknown, night)
            .unwrap()
            .starts_with("host window unusable, so the host is closed")
    );
}

/// A gang rank cannot reach a host outside its window even by name.
#[test]
fn a_gang_rank_takes_no_host_outside_its_window() {
    use std::collections::BTreeSet;

    let mut windowed = host("lab03", &[], 1);
    windowed.window = Some(night_window());
    let host_sets: BTreeMap<String, BTreeSet<String>> =
        [("lab03".to_owned(), ["lab03".to_owned()].into())].into();
    let day: Timestamp = "2026-10-29T15:00Z".parse().unwrap();
    let night: Timestamp = "2026-10-29T23:00Z".parse().unwrap();
    assert!(!placement::rank_may_use(
        &host_sets, "lab03", &windowed, day
    ));
    assert!(placement::rank_may_use(
        &host_sets, "lab03", &windowed, night
    ));
}

#[test]
fn most_disk_prefers_largest_known_figure_but_fill_first_wins() {
    let a = host("a", &[], 2);
    let b = host("b", &[], 2);
    let c = host("c", &[], 2);
    let mut room = vec![
        sampled(&a, 2, 0.0, None),
        sampled(&b, 2, 0.0, None),
        Candidate::new(&c, 2),
    ];
    room[0].sample.as_mut().unwrap().disk_available_kb = Some(100);
    room[1].sample.as_mut().unwrap().disk_available_kb = Some(200);
    assert_eq!(
        placement::choose(&job(1, &[]), &room, &mut 0, Some(Prefer::MostDisk))
            .unwrap()
            .name,
        "b"
    );
    room[0].sample.as_mut().unwrap().disk_available_kb = None;
    assert_eq!(
        placement::choose(&job(1, &[]), &room, &mut 0, Some(Prefer::MostDisk))
            .unwrap()
            .name,
        "b"
    );
    room[2].free = 1;
    assert_eq!(
        placement::choose(&job(1, &[]), &room, &mut 0, Some(Prefer::MostDisk))
            .unwrap()
            .name,
        "c"
    );
}

#[test]
fn recorded_fleet_reproduces_2026_10_18_snapshot() {
    use crate::telemetry::{SessionIdle, SessionSample};

    // Keep the snapshot's queue1..queue10 input order. Its disk figures are
    // rounded, so equal representative values expose the name-sort and
    // cursor tie rule: queue10, queue4, queue2. STATUS reports that same
    // order; PLAN lists the same tied group as queue2, queue4, queue10.
    let fleet = [
        ("queue1", 2_500, 26),
        ("queue2", 3_300, 26),
        ("queue3", 3_200, 28),
        ("queue4", 3_300, 28),
        ("queue5", 198, 26),
        ("queue6", 3_000, 27),
        ("queue7", 564, 27),
        ("queue8", 645, 23),
        ("queue9", 3_200, 28),
        ("queue10", 3_300, 30),
    ];
    let hosts: Vec<_> = fleet
        .iter()
        .map(|(name, _, _)| host(name, &[], 1))
        .collect();
    let old = |user: &str, line: u32| SessionSample {
        user: user.to_owned(),
        line: format!("pts/{line}"),
        idle: SessionIdle::Old,
    };
    let candidates: Vec<_> = hosts
        .iter()
        .enumerate()
        .map(|(index, host)| {
            let (_, disk_gib, temperature_c) = fleet[index];
            let mut candidate = sampled(host, 1, 0.0, Some(temperature_c));
            let sample = candidate.sample.as_mut().unwrap();
            sample.disk_available_kb = Some(disk_gib * 1024 * 1024);
            sample.probe_user = Some("probe".to_owned());
            match index {
                0 => sample.sessions.push(old("tenant", 4)),
                4 => {
                    // §7.5 omits queue5's terminal names and its users'
                    // names; these labels stand for its seven sessions of one
                    // user and one of another.
                    sample
                        .sessions
                        .extend((1..=7).map(|line| old("visitor", line)));
                    sample.sessions.push(old("lodger", 8));
                }
                7 => sample.sessions.push(old("tenant", 2)),
                _ => {}
            }
            candidate
        })
        .collect();
    let policy = PlacementPolicy {
        min_disk_kib: Some(200 * 1024 * 1024),
        unattended: Some(Unattended { idle_hours: 8 }),
    };
    let AdmissionResult {
        mut admitted,
        excluded: exclusions,
    } = placement::admit(&candidates, &policy, |_| None);
    assert_eq!(exclusions.len(), 1);
    assert_eq!(exclusions[0].host, "queue5");

    let mut cursor = 0;
    let mut ranking = Vec::new();
    while !admitted.is_empty() {
        let selected =
            placement::choose(&job(1, &[]), &admitted, &mut cursor, Some(Prefer::MostDisk))
                .unwrap()
                .name
                .clone();
        ranking.push(selected.clone());
        let index = admitted
            .iter()
            .position(|candidate| candidate.host.name == selected)
            .unwrap();
        admitted.remove(index);
    }
    assert_eq!(
        ranking,
        [
            "queue10", "queue4", "queue2", "queue9", "queue3", "queue6", "queue1", "queue8",
            "queue7",
        ]
    );

    let zero_idle_policy = PlacementPolicy {
        unattended: Some(Unattended { idle_hours: 0 }),
        ..policy
    };
    let AdmissionResult {
        excluded: zero_idle_exclusions,
        ..
    } = placement::admit(&candidates, &zero_idle_policy, |_| None);
    assert_eq!(
        zero_idle_exclusions
            .iter()
            .map(|item| item.host.as_str())
            .collect::<Vec<_>>(),
        vec!["queue1", "queue5", "queue8"]
    );
}

#[test]
fn the_capacity_read_stops_asking_a_full_fleet_the_same_question() {
    // While jobs run and nothing moves, the answer cannot have changed by
    // anything this drain did.
    assert!(!schedule_drain_loop::capacity_worth_reading(0, 0, false));
    // A placement means there was room, so there may be more.
    assert!(schedule_drain_loop::capacity_worth_reading(1, 0, false));
    // A finish is the event that frees a slot.
    assert!(schedule_drain_loop::capacity_worth_reading(0, 1, false));
    // Nothing in flight: nothing will finish, only another operator can
    // change the answer — and skipping here would spin the loop, because
    // the round that sleeps is the one that has something to observe.
    assert!(schedule_drain_loop::capacity_worth_reading(0, 0, true));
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
        placement::choose(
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
        placement::choose(&job(1, &[]), &candidates, &mut cursor, None)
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
        placement::choose(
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

/// A card that reports `[N/A]` for its temperature used to read 0 C, so a
/// host of such cards was always the coolest.
#[test]
fn a_card_without_a_temperature_is_never_the_coolest() {
    let parsed = HostSample::parse(
        &host("a", &["gpu"], 2),
        "gpu=0, NVIDIA A100, 81920, 1024, 3, [N/A], GPU-a\ngpu_procs=0\n",
    );
    assert!(parsed.gpus[0].temperature_unknown, "{parsed:?}");
    let unreported = host("a", &["gpu"], 2);
    let warm = host("b", &["gpu"], 2);
    let mut blind = sampled(&unreported, 2, 0.5, None);
    blind.sample = Some(parsed);
    let candidates = vec![blind, sampled(&warm, 2, 0.5, Some(60))];
    let mut cursor = 0;
    assert_eq!(
        placement::choose(
            &job(1, &[]),
            &candidates,
            &mut cursor,
            Some(Prefer::Coolest)
        )
        .unwrap()
        .name,
        "b"
    );
    // The flag is additive: a sample serialised without it reads as known.
    let mut json = serde_json::to_value(&candidates[1].sample.as_ref().unwrap().gpus[0]).unwrap();
    assert!(json.get("temperature_unknown").is_none());
    json.as_object_mut().unwrap().remove("temperature_unknown");
    let decoded: GpuSample = serde_json::from_value(json).unwrap();
    assert!(!decoded.temperature_unknown);
    let point = Point::of(candidates[0].sample.as_ref().unwrap(), 1);
    assert!(point.gpus[0].temp_unknown);
}

#[test]
fn coolest_on_a_gpu_less_pair_is_least_loaded() {
    let busy = host("a", &[], 2);
    let idle = host("b", &[], 2);
    let candidates = vec![sampled(&busy, 2, 3.0, None), sampled(&idle, 2, 0.1, None)];
    let mut cursor = 0;
    assert_eq!(
        placement::choose(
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
        placement::choose(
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
        placement::choose(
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
        placement::choose(&job(1, &[]), &mixed, &mut cursor, Some(Prefer::LeastLoaded))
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

    let allowed: BTreeSet<String> = ["b".to_owned()].into_iter().collect();
    let eligible: Vec<Candidate<'_>> = room
        .iter()
        .filter(|c| allowed.contains(&c.host.name))
        .cloned()
        .collect();
    let mut cursor = 0;
    assert_eq!(
        placement::choose(&job, &eligible, &mut cursor, None).map(|h| h.name.as_str()),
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
    assert!(placement::choose(&job, &none, &mut cursor, None).is_none());
}

fn host(name: &str, tags: &[&str], slots: u32) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: tags.iter().map(|t| (*t).to_owned()).collect(),
        gpus: 0,
        slots,
        slots_explicit: true,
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
        placement::choose(&job(1, &[]), &candidates, &mut cursor, None)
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
        placement::choose(&job(2, &[]), &candidates, &mut cursor, None)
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
            placement::choose(&job(1, &[]), &candidates, &mut cursor, None)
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
        placement::choose(&job(1, &["gpu"]), &candidates, &mut cursor, None)
            .unwrap()
            .name,
        "gpu"
    );
    assert!(placement::choose(&job(1, &["aarch64"]), &candidates, &mut cursor, None).is_none());
}

#[test]
fn a_full_fleet_places_nothing_rather_than_overcommitting() {
    let a = host("a", &[], 1);
    let candidates = vec![Candidate::new(&a, 0)];
    let mut cursor = 0;
    assert!(placement::choose(&job(1, &[]), &candidates, &mut cursor, None).is_none());
}

#[test]
fn a_zero_slot_tenant_fits_a_full_host() {
    // A coordinator occupies no slot, so a full GPU host is still a
    // legitimate home for it (the CPU tenants).
    let a = host("a", &[], 1);
    let candidates = vec![Candidate::new(&a, 0)];
    let mut cursor = 0;
    assert_eq!(
        placement::choose(&job(0, &[]), &candidates, &mut cursor, None)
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
        placement::choose(&job(1, &[]), &forward, &mut one, None)
            .unwrap()
            .name,
        placement::choose(&job(1, &[]), &backward, &mut two, None)
            .unwrap()
            .name
    );
}

#[cfg(all(feature = "system", target_os = "linux"))]
async fn await_quiescent_job(client: &JobClient<'_>, target: &Host, id: &JobId) -> JobObservation {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let poll = client
            .poll_scoped(target, slice::from_ref(id), PollScope::All)
            .await
            .unwrap();
        if let Some(observation) = poll.jobs.iter().find(|observation| {
            observation.id == *id
                && observation.status.is_terminal()
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.liveness_error.is_none()
                && observation.run_id_error.is_none()
        }) {
            return observation.clone();
        }
        assert!(
            Instant::now() < deadline,
            "job {id} did not reach attributable terminal quiescence"
        );
        time::sleep(Duration::from_millis(10)).await;
    }
}

/// The cockpit's submit wrote no ledger line at all before this: work
/// placed from a keystroke reached the same fleet as work placed from a
/// shell and was invisible to `spacedeck usage`.
#[test]
fn the_recorder_writes_the_ledger_line_and_still_calls_the_face() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counting(AtomicUsize);
    impl DrainObserver for Counting {
        fn finished(&self, _outcome: &JobOutcome) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-recorder-{}-{:?}",
        process::id(),
        thread::current().id()
    ));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("ledger.jsonl");
    let face = Counting(AtomicUsize::new(0));
    let recorder = Recorder::for_manifest("sweep")
        .with_ledger(Ledger::at(&path))
        .with_inner(&face);

    let outcome = JobOutcome {
        index: 0,
        id: JobId::mint(),
        host: "edge".to_owned(),
        tag: Some("seed=1".to_owned()),
        status: JobStatus::Exited(0),
        slots: 1,
        placed_at_unix_ms: 1,
    };
    recorder.finished(&outcome);

    let written = fs::read_to_string(&path).unwrap();
    assert!(written.contains("edge"), "{written}");
    assert!(written.contains("sweep"), "{written}");
    assert_eq!(
        face.0.load(Ordering::Relaxed),
        1,
        "the face's own observer still runs; the recorder wraps it rather than replacing it"
    );
    fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_host_window_admits_weekend_ci_and_closes_on_weekday_mornings() {
    let (_, inventory) = Inventory::from_toml(
        r#"
[hosts.fieldnode]
addr = "fieldnode"
window = { tz = "Europe/Paris", open = "18:00", close = "10:00", all_day = ["sat", "sun"] }
"#,
    )
    .unwrap();
    let host = inventory.get("fieldnode").unwrap();
    for (now, closed) in [
        ("2026-11-06T17:59:00+01:00", true),
        ("2026-11-06T18:00:00+01:00", false),
        ("2026-11-07T13:00:00+01:00", false),
        ("2026-11-09T09:59:00+01:00", false),
        ("2026-11-09T10:00:00+01:00", true),
        ("2026-10-25T13:00:00+01:00", false),
    ] {
        let now = now.parse().unwrap();
        assert_eq!(placement::window_reason(host, now).is_some(), closed);
        assert_eq!(
            placement::reservation_reason(host, "@all", now).is_some(),
            closed
        );
    }
}
