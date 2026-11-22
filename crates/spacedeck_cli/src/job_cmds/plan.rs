//! The `--plan` preview: placement, command previews and policy evidence, before anything runs.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::error::CliError;
use jiff::Timestamp;
use spacedeck::contract::ErrorCode;
use spacedeck::jobs::JobClient;
use spacedeck::manifest::{
    Command as ManifestCommand, JobPreview, Manifest, ManifestError, PlacementPolicy, Prefer,
};
use spacedeck::schedule::{AdmissionResult, CheckedPlacementRead};
use spacedeck::{Host, contract, manifest, schedule, sync};

/// Classifies a failed command-preview render as invalid manifest input.
pub(super) fn preview_error(error: &ManifestError) -> CliError {
    CliError::classified(
        format!("cannot render manifest command preview: {error}"),
        ErrorCode::InvalidManifest,
    )
}

pub(super) fn preview_json(preview: &JobPreview) -> serde_json::Value {
    serde_json::json!(preview)
}

/// Live evidence for a policy matrix plan. Rankings start at the initial cursor.
pub(super) struct MatrixPolicyPlan {
    rankings: Vec<JobRanking>,
    excluded: Vec<schedule::Exclusion>,
}

/// One job's ranking among the admitted hosts, and every admitted host in its
/// host set that it cannot take now, with [`schedule::no_room`]'s reason: a
/// busy host is not a policy exclusion, but it must not vanish from the plan.
struct JobRanking {
    index: usize,
    hosts: Vec<String>,
    no_room: Vec<schedule::Exclusion>,
}

pub(super) async fn matrix_policy_plan(
    client: &JobClient<'_>,
    prepared: &schedule::Prepared,
    config: &spacedeck::Config,
) -> MatrixPolicyPlan {
    let options = super::submit::submit_options(config, None, false, false);
    let CheckedPlacementRead { room, refused } = schedule::read_placement_checked(
        client,
        &prepared.hosts,
        options.sampler.as_deref(),
        &prepared.manifest.placement_disk_paths(),
    )
    .await;
    policy_evidence(
        &room,
        &refused,
        &prepared.manifest.manifest.policy(),
        prepared.manifest.manifest.prefer,
        &prepared.hosts,
        &prepared.planned,
        &prepared.host_sets,
        Timestamp::now(),
    )
}

/// The hosts a window or a weekday reservation keeps from every planned job
/// at `now`, with the reason. A host reserved for only some
/// jobs' expressions is named in those jobs' rankings instead.
fn reserved_for_all(
    hosts: &[Host],
    planned: &[spacedeck::PlannedJob],
    now: Timestamp,
) -> Vec<schedule::Exclusion> {
    hosts
        .iter()
        .filter_map(|host| {
            let mut reasons = planned
                .iter()
                .map(|job| schedule::reservation_reason(host, &job.on, now));
            let first = reasons.next()??;
            reasons
                .all(|reason| reason.is_some())
                .then(|| schedule::Exclusion {
                    host: host.name.clone(),
                    reason: first,
                })
        })
        .collect()
}

/// The policy evidence one placement room supports: admission's exclusions,
/// then each candidate host the room has no entry for — with its identity
/// mismatch when the probe contradicted its entry — then every job's
/// ranking among the admitted hosts and the admitted hosts it has no room on,
/// a weekday reservation judged at `now` among the reasons.
/// Pure, so a recorded room exercises it without a transport.
#[allow(clippy::too_many_arguments)]
fn policy_evidence(
    room: &[schedule::Candidate<'_>],
    refused: &[schedule::IdentityRefusal],
    policy: &PlacementPolicy,
    prefer: Option<Prefer>,
    hosts: &[Host],
    planned: &[spacedeck::PlannedJob],
    host_sets: &BTreeMap<String, BTreeSet<String>>,
    now: Timestamp,
) -> MatrixPolicyPlan {
    let AdmissionResult {
        admitted,
        mut excluded,
    } = schedule::admit(room, policy, |_| None);
    for host in hosts {
        if !room
            .iter()
            .any(|candidate| candidate.host.name == host.name)
        {
            excluded.push(
                refused
                    .iter()
                    .find(|refusal| refusal.host == host.name)
                    .map_or_else(
                        || schedule::Exclusion {
                            host: host.name.clone(),
                            reason: "no telemetry sample".to_owned(),
                        },
                        schedule::IdentityRefusal::exclusion,
                    ),
            );
        }
    }
    let rankings = planned
        .iter()
        .map(|job| {
            let mut reserved = Vec::new();
            let mut remaining: Vec<_> = admitted
                .iter()
                .filter(|candidate| {
                    host_sets
                        .get(&job.on)
                        .is_none_or(|names| names.contains(&candidate.host.name))
                })
                .filter(|candidate| {
                    match schedule::reservation_reason(candidate.host, &job.on, now) {
                        Some(reason) => {
                            reserved.push(schedule::Exclusion {
                                host: candidate.host.name.clone(),
                                reason,
                            });
                            false
                        }
                        None => true,
                    }
                })
                .cloned()
                .collect();
            let mut names = Vec::new();
            while let Some(host) = schedule::choose(job, &remaining, &mut 0, prefer) {
                names.push(host.name.clone());
                remaining.retain(|candidate| candidate.host.name != host.name);
            }
            // `choose` stops only when no remaining host fits, so each one
            // left has a reason; a reserved host has its reservation.
            let no_room = reserved
                .into_iter()
                .chain(remaining.iter().filter_map(|candidate| {
                    schedule::no_room(job, candidate).map(|reason| schedule::Exclusion {
                        host: candidate.host.name.clone(),
                        reason,
                    })
                }))
                .collect();
            JobRanking {
                index: job.index,
                hosts: names,
                no_room,
            }
        })
        .collect();
    MatrixPolicyPlan { rankings, excluded }
}

/// The policy fields of the `--plan` envelope, with the window judged at `now`.
fn policy_plan_json(
    manifest: &Manifest,
    evidence: Option<&MatrixPolicyPlan>,
    now: Timestamp,
) -> serde_json::Value {
    let mut body = serde_json::Map::new();
    if let Some(window) = &manifest.manifest.window {
        body.insert(
            "window".to_owned(),
            serde_json::json!({
                "tz": window.tz, "open": window.open, "close": window.close,
                "is_open": window.contains(now).ok(),
                "verdict": window.verdict(now).unwrap_or_else(|error| error.to_string()),
            }),
        );
    }
    if let Some(size) = &manifest.manifest.min_disk_avail {
        body.insert("min_disk_avail".to_owned(), serde_json::json!(size));
    }
    if let Some(size) = &manifest.manifest.memory_max {
        body.insert("memory_max".to_owned(), serde_json::json!(size));
    }
    if let Some(unattended) = &manifest.manifest.unattended {
        body.insert("unattended".to_owned(), serde_json::json!(unattended));
    }
    if let Some(evidence) = evidence {
        body.insert(
            "excluded".to_owned(),
            serde_json::json!(
                evidence
                    .excluded
                    .iter()
                    .map(|e| serde_json::json!({"host": e.host, "reason": e.reason}))
                    .collect::<Vec<_>>()
            ),
        );
        body.insert(
            "ranked_candidates".to_owned(),
            serde_json::json!(
                evidence
                    .rankings
                    .iter()
                    .map(|ranking| serde_json::json!({
                        "index": ranking.index,
                        "hosts": ranking.hosts,
                        "no_room": ranking
                            .no_room
                            .iter()
                            .map(|e| serde_json::json!({"host": e.host, "reason": e.reason}))
                            .collect::<Vec<_>>(),
                    }))
                    .collect::<Vec<_>>()
            ),
        );
    }
    serde_json::Value::Object(body)
}

/// The policy lines of the prose `--plan`, one per line, with the window
/// judged at `now`: the same evidence [`policy_plan_json`] carries.
fn policy_plan_text(
    manifest: &Manifest,
    evidence: Option<&MatrixPolicyPlan>,
    now: Timestamp,
) -> String {
    let mut text = String::new();
    write_policy_keys(&mut text, manifest, now);
    if let Some(evidence) = evidence {
        write_policy_evidence(&mut text, evidence);
    }
    write_prefer(&mut text, manifest.manifest.prefer);
    text
}

/// The manifest's placement policy keys, each when set.
fn write_policy_keys(text: &mut String, manifest: &Manifest, now: Timestamp) {
    if let Some(window) = &manifest.manifest.window {
        let _ = writeln!(
            text,
            "  window: {}",
            window
                .verdict(now)
                .unwrap_or_else(|error| error.to_string())
        );
    }
    if let Some(size) = &manifest.manifest.min_disk_avail {
        let _ = writeln!(text, "  min_disk_avail: {size}");
    }
    if let Some(size) = &manifest.manifest.memory_max {
        let _ = writeln!(text, "  memory_max: {size}");
    }
    if let Some(unattended) = &manifest.manifest.unattended {
        let _ = writeln!(text, "  unattended: idle_hours = {}", unattended.idle_hours);
    }
}

/// The hosts the sampled policy evidence excluded, and each job's ranking.
fn write_policy_evidence(text: &mut String, evidence: &MatrixPolicyPlan) {
    for excluded in &evidence.excluded {
        let _ = writeln!(text, "  excluded {}: {}", excluded.host, excluded.reason);
    }
    for ranking in &evidence.rankings {
        let _ = writeln!(
            text,
            "  ranked [{}]: {}",
            ranking.index,
            ranking.hosts.join(", ")
        );
        if !ranking.no_room.is_empty() {
            let hosts: Vec<String> = ranking
                .no_room
                .iter()
                .map(|e| format!("{} ({})", e.host, e.reason))
                .collect();
            let _ = writeln!(text, "  no room [{}]: {}", ranking.index, hosts.join(", "));
        }
    }
}

/// What `prefer` breaks ties by, when the manifest sets it.
fn write_prefer(text: &mut String, prefer: Option<Prefer>) {
    match prefer {
        Some(Prefer::Coolest) => {
            let _ = writeln!(
                text,
                "  prefer: coolest — among equally free hosts, the one whose hottest GPU is \
                 coolest; least-loaded where no GPU reports a temperature"
            );
        }
        Some(prefer) => {
            let _ = writeln!(text, "  prefer: {prefer} — among equally free hosts only");
        }
        None => {}
    }
}

/// The `--plan` envelope for a matrix manifest.
///
/// Split out from the prose form because the two say the same things in two
/// languages and neither is short.
#[allow(clippy::too_many_arguments)]
fn plan_json(
    manifest: &Manifest,
    previews: &[JobPreview],
    planned: &[spacedeck::PlannedJob],
    hosts: &[Host],
    expression: &str,
    shell_form: bool,
    unknown: &[&str],
    run_id: &str,
    policy_plan: Option<&MatrixPolicyPlan>,
) {
    let jobs: Vec<_> = previews.iter().map(preview_json).collect();
    let mut body = serde_json::json!({
        "schema": contract::SCHEMA,
        "ok": true,
        "command": "submit",
        "plan": true,
        "manifest": manifest.manifest.name,
        "run_id": run_id,
        "run_id_status": "proposed",
        "on": expression,
        "shell_form": shell_form,
        "candidates": eligible_candidates(manifest, hosts),
        "prefer": manifest.manifest.prefer.map(|p| p.to_string()),
        // The hooks move files before and after the jobs, so a plan
        // that omits them is not "exactly what would happen".
        "sync_before": manifest.manifest.sync_before,
        "sync_after": manifest.manifest.sync_after,
        "unknown_sync_profiles": unknown,
        "jobs": jobs,
    });
    let reserved = reserved_for_all(hosts, planned, Timestamp::now());
    if let (Some(body), false) = (body.as_object_mut(), reserved.is_empty()) {
        body.insert(
            "reserved".to_owned(),
            serde_json::json!(
                reserved
                    .iter()
                    .map(|e| serde_json::json!({"host": e.host, "reason": e.reason}))
                    .collect::<Vec<_>>()
            ),
        );
    }
    if let (Some(body), Some(policy)) = (
        body.as_object_mut(),
        policy_plan_json(manifest, policy_plan, Timestamp::now()).as_object(),
    ) {
        body.extend(policy.clone());
    }
    println!("{body}");
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn plan(
    json: bool,
    manifest: &Manifest,
    planned: &[spacedeck::PlannedJob],
    hosts: &[Host],
    expression: &str,
    config: &spacedeck::Config,
    run_id: &str,
    policy_plan: Option<&MatrixPolicyPlan>,
) -> Result<(), CliError> {
    let previews =
        manifest::preview_matrix(manifest, planned).map_err(|error| preview_error(&error))?;
    let shell_form = manifest
        .job
        .command
        .as_ref()
        .is_some_and(ManifestCommand::is_shell);
    // A hook naming a profile this config does not define stops the submit when
    // it is reached, so a plan that lists it as though it would run promises
    // something that cannot happen. `--plan` is the one output whose whole
    // value is that it is exactly what would occur.
    let unknown: Vec<&str> = manifest
        .manifest
        .sync_before
        .iter()
        .chain(&manifest.manifest.sync_after)
        .filter(|name| sync::lookup(&config.sync, name).is_err())
        .map(String::as_str)
        .collect();
    if json {
        plan_json(
            manifest,
            &previews,
            planned,
            hosts,
            expression,
            shell_form,
            &unknown,
            run_id,
            policy_plan,
        );
        return Ok(());
    }

    println!(
        "manifest {} — {} job(s) on {} candidate host(s) matching {expression}",
        manifest.manifest.name,
        planned.len(),
        hosts.len()
    );
    println!("  proposed run {run_id}");
    print_plan_hooks(manifest, &unknown, shell_form);
    for job in planned {
        println!(
            "  [{:>3}] {}  slots={}",
            job.index,
            axes_text(job),
            job.slots
        );
    }
    if !previews.is_empty() {
        println!("  commands:");
        let mut commands = String::new();
        manifest::append_command_previews(&mut commands, &previews);
        print!("{commands}");
    }
    let eligible = eligible_candidates(manifest, hosts);
    println!("  candidates: {}", eligible.join(", "));
    if eligible.is_empty() {
        println!("  nothing matches the required tags, so nothing would be placed");
    }
    for reserved in reserved_for_all(hosts, planned, Timestamp::now()) {
        println!("  reserved {}: {}", reserved.host, reserved.reason);
    }
    print!(
        "{}",
        policy_plan_text(manifest, policy_plan, Timestamp::now())
    );
    Ok(())
}

/// The syncs a matrix plan runs around its jobs, the hooks that cannot run,
/// and the shell-form warning.
fn print_plan_hooks(manifest: &Manifest, unknown: &[&str], shell_form: bool) {
    // Before the jobs, because that is when it happens — and because a
    // `sync_before` that fails stops the submit, so it is the first thing that
    // can go wrong. `--plan` promises "exactly what would happen"; a plan that
    // omits a file transfer to every host does not keep that promise.
    if !manifest.manifest.sync_before.is_empty() {
        println!(
            "  first, sync: {} (and the submit stops if one fails)",
            manifest.manifest.sync_before.join(", ")
        );
    }
    if !manifest.manifest.sync_after.is_empty() {
        println!(
            "  afterwards, sync: {}",
            manifest.manifest.sync_after.join(", ")
        );
    }
    if !unknown.is_empty() {
        println!(
            "  but this configuration defines no sync profile named {}, so the submit stops \
             when it reaches that hook",
            unknown.join(", ")
        );
    }
    if shell_form {
        // Named in the plan because it is the one form where a parameter value
        // reaches a shell as syntax rather than as data.
        println!(
            "  note: this manifest uses the string command form, which the remote shell parses"
        );
    }
}

/// A planned job's axes as `k=v` pairs, or `-` for none.
fn axes_text(job: &spacedeck::PlannedJob) -> String {
    if job.axes.is_empty() {
        "-".to_owned()
    } else {
        job.axes
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

fn eligible_candidates<'a>(manifest: &Manifest, hosts: &'a [Host]) -> Vec<&'a str> {
    hosts
        .iter()
        .filter(|host| {
            manifest
                .manifest
                .require
                .iter()
                .all(|tag| host.tags.iter().any(|host_tag| host_tag == tag))
        })
        .map(|host| host.name.as_str())
        .collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
