//! Tests for the `--plan` command previews and policy evidence.

use super::super::test_support::test_host;
use std::collections::BTreeMap;

use spacedeck::Host;
use spacedeck::manifest::Manifest;
use spacedeck::schedule;
use spacedeck::telemetry::{HostSample, SessionIdle, SessionSample};

#[test]
fn command_preview_json_resolves_axes_and_shell_form_without_private_fields() {
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "preview-matrix"
on = "edge"
[matrix]
algo = ["ppo"]
[job]
cwd = "/private/work"
env = { SECRET = "do-not-project" }
command = "run --algo {algo} --id {job_id} --host {host}"
"#,
    )
    .expect("matrix manifest");
    let planned = manifest.expand(8).expect("matrix expansion");
    let previews =
        spacedeck::manifest::preview_matrix(&manifest, &planned).expect("command preview");
    let body = super::preview_json(&previews[0]);

    assert_eq!(body["axes"]["algo"], "ppo");
    assert_eq!(
        body["command"],
        "run --algo ppo --id {job_id} --host {host}"
    );
    assert!(body.get("env").is_none(), "secret environment leaked");
    assert!(body.get("cwd").is_none(), "working directory leaked");
    assert!(body.get("brace_escapes").is_none());
}

#[test]
fn require_candidates_are_identical_for_json_and_text() {
    let manifest = Manifest::from_toml(
        "[manifest]\nname = \"required\"\non = \"edge\"\nrequire = [\"gpu\"]\n[job]\ncommand = [\"true\"]\n",
    )
    .expect("manifest");
    let mut gpu = test_host("gpu-host");
    gpu.tags = vec!["gpu".to_owned()];
    let no_gpu = test_host("cpu-host");
    assert_eq!(
        super::eligible_candidates(&manifest, &[gpu, no_gpu]),
        ["gpu-host"]
    );
}

#[test]
fn gang_command_preview_keeps_rank_and_rendezvous_symbolic() {
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "preview-gang"
kind = "gang"
on = "edge"
workers = 2
require = ["gpu"]
[job]
env = { SECRET = "do-not-project" }
command = ["train", "{rank}", "{role}", "{host}", "{job_id}", "{coord}", "{{.ID}}"]
"#,
    )
    .expect("gang manifest");
    let plan = spacedeck::gang::GangPlan::from_manifest(&manifest).expect("gang plan");
    let previews = plan.command_previews().expect("gang previews");
    let body = super::preview_json(&previews[1]);

    assert_eq!(body["rank"], 1);
    assert_eq!(body["require"], serde_json::json!(["gpu"]));
    assert_eq!(
        body["command"],
        serde_json::json!([
            "train", "1", "worker", "{host}", "{job_id}", "{coord}", "{.ID}"
        ])
    );
    assert_eq!(body["brace_escapes"], true);
    assert!(body.get("env").is_none(), "secret environment leaked");
}

/// Synthetic disk samples cover the placement policy boundary.
const RECORDED_DISK_GIB: [(&str, u64); 10] = [
    ("queue1", 2_500),
    ("queue2", 3_300),
    ("queue3", 3_200),
    ("queue4", 3_300),
    ("queue5", 198),
    ("queue6", 3_000),
    ("queue7", 564),
    ("queue8", 645),
    ("queue9", 3_200),
    ("queue10", 3_300),
];

/// The fixture covers a missing host and stale sessions in placement results.
fn recorded_room<'a>(hosts: &'a [Host], missing: &str) -> Vec<schedule::Candidate<'a>> {
    let old = |user: &str, line: u32| SessionSample {
        user: user.to_owned(),
        line: format!("pts/{line}"),
        idle: SessionIdle::Old,
    };
    hosts
        .iter()
        .zip(RECORDED_DISK_GIB)
        .filter(|(host, _)| host.name != missing)
        .map(|(host, (_, disk_gib))| {
            let mut sample = HostSample {
                host: host.name.clone(),
                reachable: true,
                slots: host.slots,
                disk_available_kb: Some(disk_gib * 1024 * 1024),
                probe_user: Some("probe".to_owned()),
                ..HostSample::default()
            };
            match host.name.as_str() {
                "queue1" => sample.sessions.push(old("tenant", 4)),
                "queue5" => {
                    sample
                        .sessions
                        .extend((1..=7).map(|line| old("visitor", line)));
                    sample.sessions.push(old("lodger", 8));
                }
                "queue8" => sample.sessions.push(old("tenant", 2)),
                _ => {}
            }
            schedule::Candidate {
                host,
                free: 1,
                sample: Some(sample),
            }
        })
        .collect()
}

/// A host the placement read refused because its probe contradicted its
/// pinned machine id is excluded with that reason rather than as a host with
/// no telemetry sample.
#[test]
fn an_identity_refusal_names_the_mismatch_in_the_exclusions() {
    let hosts: Vec<_> = RECORDED_DISK_GIB
        .iter()
        .map(|(name, _)| test_host(name))
        .collect();
    let room = recorded_room(&hosts, "queue7");
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "identity"
on = "@queues"
min_disk_avail = "1G"
[job]
command = ["true"]
"#,
    )
    .expect("policy manifest");
    let planned = manifest.expand(8).expect("matrix expansion");
    let refused = [schedule::IdentityRefusal {
        host: "queue7".to_owned(),
        mismatch: spacedeck::inventory::IdentityMismatch {
            field: "machine_id",
            expected: "aaaa".to_owned(),
            probed: "bbbb".to_owned(),
        },
    }];
    let evidence = super::policy_evidence(
        &room,
        &refused,
        &manifest.manifest.policy(),
        manifest.manifest.prefer,
        &hosts,
        &planned,
        &BTreeMap::new(),
        "2026-10-18T12:00Z".parse().unwrap(),
    );
    let excluded: Vec<(&str, &str)> = evidence
        .excluded
        .iter()
        .map(|e| (e.host.as_str(), e.reason.as_str()))
        .collect();
    assert_eq!(
        excluded,
        [(
            "queue7",
            r#"not the machine the inventory describes: machine_id expected "aaaa", the host reports "bbbb""#
        )]
    );
}

/// The fixture covers a closed window, disk floor and idle policy. The plan lists excluded and eligible hosts.
#[test]
fn recorded_ten_host_plan_shows_each_exclusion() {
    let hosts: Vec<_> = RECORDED_DISK_GIB
        .iter()
        .map(|(name, _)| test_host(name))
        .collect();
    let room = recorded_room(&hosts, "queue7");
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "recorded"
on = "@queues"
window = { tz = "Europe/Paris", open = "22:00", close = "06:00" }
min_disk_avail = "200G"
unattended = { idle_hours = 0 }
prefer = "most-disk"
[job]
command = ["true"]
slots_per_job = 1
"#,
    )
    .expect("policy manifest");
    let planned = manifest.expand(8).expect("matrix expansion");
    let evidence = super::policy_evidence(
        &room,
        &[],
        &manifest.manifest.policy(),
        manifest.manifest.prefer,
        &hosts,
        &planned,
        &BTreeMap::new(),
        "2026-10-18T12:00Z".parse().unwrap(),
    );
    let now: jiff::Timestamp = "2026-10-18T12:00Z".parse().unwrap();

    let body = super::policy_plan_json(&manifest, Some(&evidence), now);
    assert_eq!(body["window"]["is_open"], false);
    let verdict = body["window"]["verdict"].as_str().unwrap();
    assert!(verdict.contains("Europe/Paris"), "{verdict}");
    assert!(verdict.contains("opens 22:00"), "{verdict}");
    let excluded: Vec<(&str, &str)> = body["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["host"].as_str().unwrap(), e["reason"].as_str().unwrap()))
        .collect();
    assert_eq!(
        excluded,
        [
            ("queue1", "session tenant on pts/4 idle old"),
            ("queue5", "free disk 207618048 KiB below 209715200 KiB"),
            ("queue8", "session tenant on pts/2 idle old"),
            ("queue7", "no telemetry sample"),
        ]
    );

    let ranked: Vec<&str> = body["ranked_candidates"][0]["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|host| host.as_str().unwrap())
        .collect();
    // The 3,300 GiB tie first, name-sorted, then 3,200 GiB, then 3,000 GiB.
    assert_eq!(
        ranked,
        ["queue10", "queue2", "queue4", "queue3", "queue9", "queue6"]
    );
    assert!(
        ranked
            .iter()
            .all(|host| excluded.iter().all(|(out, _)| out != host))
    );

    let text = super::policy_plan_text(&manifest, Some(&evidence), now);
    assert!(
        text.lines()
            .any(|line| line == format!("  window: {verdict}")),
        "{text}"
    );
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("  excluded "))
        .collect();
    let expected: Vec<String> = excluded
        .iter()
        .map(|(host, reason)| format!("  excluded {host}: {reason}"))
        .collect();
    assert_eq!(lines, expected, "{text}");
}

/// An admitted host without room appears with its exclusion reason in both
/// the JSON envelope and the prose.
#[test]
fn an_admitted_host_without_room_is_named_with_its_reason() {
    let mut hosts: Vec<_> = RECORDED_DISK_GIB
        .iter()
        .map(|(name, _)| test_host(name))
        .collect();
    for host in &mut hosts {
        if host.name != "queue9" {
            host.tags = vec!["aarch64".to_owned()];
        }
    }
    let mut room = recorded_room(&hosts, "queue7");
    for candidate in &mut room {
        if candidate.host.name == "queue4" {
            candidate.free = 0;
        }
    }
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "recorded"
on = "@queues"
require = ["aarch64"]
min_disk_avail = "200G"
unattended = { idle_hours = 0 }
prefer = "most-disk"
[job]
command = ["true"]
slots_per_job = 1
"#,
    )
    .expect("policy manifest");
    let planned = manifest.expand(8).expect("matrix expansion");
    let evidence = super::policy_evidence(
        &room,
        &[],
        &manifest.manifest.policy(),
        manifest.manifest.prefer,
        &hosts,
        &planned,
        &BTreeMap::new(),
        "2026-10-18T12:00Z".parse().unwrap(),
    );
    let now: jiff::Timestamp = "2026-10-18T12:00Z".parse().unwrap();

    let body = super::policy_plan_json(&manifest, Some(&evidence), now);
    let ranking = &body["ranked_candidates"][0];
    assert_eq!(
        ranking["hosts"],
        serde_json::json!(["queue10", "queue2", "queue3", "queue6"])
    );
    assert_eq!(
        ranking["no_room"],
        serde_json::json!([
            {"host": "queue4", "reason": "0 free slot(s), the job needs 1"},
            {"host": "queue9", "reason": "lacks required tag \"aarch64\""},
        ])
    );
    let excluded: Vec<&str> = body["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["host"].as_str().unwrap())
        .collect();
    assert_eq!(excluded, ["queue1", "queue5", "queue8", "queue7"]);

    let text = super::policy_plan_text(&manifest, Some(&evidence), now);
    assert!(
        text.lines().any(|line| line
            == "  no room [0]: queue4 (0 free slot(s), the job needs 1), queue9 (lacks required \
                tag \"aarch64\")"),
        "{text}"
    );
}

/// A weekday reservation keeps a host out of a broad set on the
/// other days, judged in the reservation's timezone, and names it among the
/// job's hosts without room; naming the host exactly overrides it.
#[test]
fn a_reserved_host_ranks_only_on_its_days_or_by_name() {
    let mut hosts: Vec<_> = RECORDED_DISK_GIB
        .iter()
        .map(|(name, _)| test_host(name))
        .collect();
    for host in &mut hosts {
        host.tags = vec!["aarch64".to_owned()];
        if host.name == "queue2" {
            host.reserve = Some(spacedeck::inventory::Reservation {
                tz: "Europe/Paris".to_owned(),
                days: vec![
                    spacedeck::inventory::Weekday::Sat,
                    spacedeck::inventory::Weekday::Sun,
                ],
            });
        }
    }
    let room = recorded_room(&hosts, "queue7");
    let evidence_for = |on: &str, now: &str| {
        let manifest = Manifest::from_toml(&format!(
            "[manifest]\nname = \"recorded\"\non = \"{on}\"\nrequire = [\"aarch64\"]\n\
             min_disk_avail = \"200G\"\nunattended = {{ idle_hours = 0 }}\n\
             prefer = \"most-disk\"\n[job]\ncommand = [\"true\"]\nslots_per_job = 1\n"
        ))
        .expect("policy manifest");
        let planned = manifest.expand(8).expect("matrix expansion");
        let now: jiff::Timestamp = now.parse().unwrap();
        let evidence = super::policy_evidence(
            &room,
            &[],
            &manifest.manifest.policy(),
            manifest.manifest.prefer,
            &hosts,
            &planned,
            &BTreeMap::new(),
            now,
        );
        (
            super::policy_plan_json(&manifest, Some(&evidence), now),
            super::policy_plan_text(&manifest, Some(&evidence), now),
        )
    };
    let reason = "reserved for sat, sun (Europe/Paris); name the host to use it";

    // Friday 23:30 in Paris: reserved, and named with its reason.
    let (body, text) = evidence_for("@queues", "2026-10-23T21:30Z");
    let ranking = &body["ranked_candidates"][0];
    assert!(
        ranking["hosts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|host| host != "queue2"),
        "{body}"
    );
    assert_eq!(
        ranking["no_room"][0],
        serde_json::json!({"host": "queue2", "reason": reason})
    );
    assert!(text.contains(&format!("queue2 ({reason})")), "{text}");

    // Saturday 00:30 in Paris, still Friday in UTC: open.
    let (body, _) = evidence_for("@queues", "2026-10-23T22:30Z");
    assert!(
        body["ranked_candidates"][0]["hosts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|host| host == "queue2"),
        "{body}"
    );

    // Named exactly, it ranks on a weekday too.
    let (body, _) = evidence_for("@queues,queue2", "2026-10-23T21:30Z");
    assert!(
        body["ranked_candidates"][0]["hosts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|host| host == "queue2"),
        "{body}"
    );
}
