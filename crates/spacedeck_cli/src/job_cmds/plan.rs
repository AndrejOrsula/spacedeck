//! The `--plan` preview: placement, command previews and policy evidence, before anything runs.

use super::submit::submit_options;
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::ErrorCode;
use spacedeck::jobs::JobClient;
use spacedeck::manifest::{Command as ManifestCommand, Manifest};
use spacedeck::schedule;

/// Classifies a failed command-preview render as invalid manifest input.
pub(super) fn preview_error(error: &spacedeck::manifest::ManifestError) -> CliError {
    CliError::classified(
        format!("cannot render manifest command preview: {error}"),
        ErrorCode::InvalidManifest,
    )
}

pub(super) fn preview_json(preview: &spacedeck::manifest::JobPreview) -> serde_json::Value {
    serde_json::json!(preview)
}

/// Live evidence for a policy matrix plan. Rankings start at the initial cursor.
pub(super) struct MatrixPolicyPlan {
    rankings: Vec<(usize, Vec<String>)>,
    excluded: Vec<schedule::Exclusion>,
}

pub(super) async fn matrix_policy_plan(
    client: &JobClient<'_>,
    prepared: &schedule::Prepared,
    config: &spacedeck::Config,
) -> MatrixPolicyPlan {
    let options = submit_options(config, None, false, false);
    let room = schedule::read_placement(
        client,
        &prepared.hosts,
        options.sampler.as_deref(),
        &prepared.manifest.placement_disk_paths(),
    )
    .await;
    let (admitted, mut excluded) =
        schedule::admit(&room, &prepared.manifest.manifest.policy(), |_| None);
    for host in &prepared.hosts {
        if !room
            .iter()
            .any(|candidate| candidate.host.name == host.name)
        {
            excluded.push(schedule::Exclusion {
                host: host.name.clone(),
                reason: "no telemetry sample".to_owned(),
            });
        }
    }
    let rankings = prepared
        .planned
        .iter()
        .map(|job| {
            let mut remaining: Vec<_> = admitted
                .iter()
                .filter(|candidate| {
                    prepared
                        .host_sets
                        .get(&job.on)
                        .is_none_or(|names| names.contains(&candidate.host.name))
                })
                .cloned()
                .collect();
            let mut names = Vec::new();
            while let Some(host) =
                schedule::choose(job, &remaining, &mut 0, prepared.manifest.manifest.prefer)
            {
                names.push(host.name.clone());
                remaining.retain(|candidate| candidate.host.name != host.name);
            }
            (job.index, names)
        })
        .collect();
    MatrixPolicyPlan { rankings, excluded }
}

fn policy_plan_json(manifest: &Manifest, evidence: Option<&MatrixPolicyPlan>) -> serde_json::Value {
    let mut body = serde_json::Map::new();
    if let Some(window) = &manifest.manifest.window {
        let now = jiff::Timestamp::now();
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
                    .map(|(index, hosts)| serde_json::json!({"index": index, "hosts": hosts}))
                    .collect::<Vec<_>>()
            ),
        );
    }
    serde_json::Value::Object(body)
}

/// The `--plan` envelope for a matrix manifest.
///
/// Split out from the prose form because the two say the same things in two
/// languages and neither is short.
#[allow(clippy::too_many_arguments)]
fn plan_json(
    manifest: &Manifest,
    previews: &[spacedeck::manifest::JobPreview],
    hosts: &[Host],
    expression: &str,
    shell_form: bool,
    unknown: &[&String],
    run_id: &str,
    policy_plan: Option<&MatrixPolicyPlan>,
) {
    let jobs: Vec<_> = previews.iter().map(preview_json).collect();
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "command": "submit",
        "plan": true,
        "manifest": manifest.manifest.name,
        "run_id": run_id,
        "run_id_status": "proposed",
        "on": expression,
        "shell_form": shell_form,
        "candidates": hosts.iter().map(|h| &h.name).collect::<Vec<_>>(),
        "prefer": manifest.manifest.prefer.map(|p| p.to_string()),
        // The hooks move files before and after the jobs, so a plan
        // that omits them is not "exactly what would happen".
        "sync_before": manifest.manifest.sync_before,
        "sync_after": manifest.manifest.sync_after,
        "unknown_sync_profiles": unknown,
        "jobs": jobs,
    });
    if let (Some(body), Some(policy)) = (
        body.as_object_mut(),
        policy_plan_json(manifest, policy_plan).as_object(),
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
    let previews = spacedeck::manifest::preview_matrix(manifest, planned)
        .map_err(|error| preview_error(&error))?;
    let shell_form = manifest
        .job
        .command
        .as_ref()
        .is_some_and(ManifestCommand::is_shell);
    // A hook naming a profile this config does not define stops the submit when
    // it is reached, so a plan that lists it as though it would run promises
    // something that cannot happen. `--plan` is the one output whose whole
    // value is that it is exactly what would occur.
    let unknown: Vec<&String> = manifest
        .manifest
        .sync_before
        .iter()
        .chain(&manifest.manifest.sync_after)
        .filter(|name| spacedeck::sync::lookup(&config.sync, name).is_err())
        .collect();
    if json {
        plan_json(
            manifest,
            &previews,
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
        let names: Vec<&str> = unknown.iter().map(|n| n.as_str()).collect();
        println!(
            "  but this configuration defines no sync profile named {}, so the submit stops \
             when it reaches that hook",
            names.join(", ")
        );
    }
    if shell_form {
        // Named in the plan because it is the one form where a parameter value
        // reaches a shell as syntax rather than as data.
        println!(
            "  note: this manifest uses the string command form, which the remote shell parses"
        );
    }
    for job in planned {
        let axes = if job.axes.is_empty() {
            "-".to_owned()
        } else {
            job.axes
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        println!("  [{:>3}] {axes}  slots={}", job.index, job.slots);
    }
    if !previews.is_empty() {
        println!("  commands:");
        let mut commands = String::new();
        spacedeck::manifest::append_command_previews(&mut commands, &previews);
        print!("{commands}");
    }
    let eligible: Vec<&str> = hosts
        .iter()
        .filter(|h| {
            manifest
                .manifest
                .require
                .iter()
                .all(|tag| h.tags.iter().any(|t| t == tag))
        })
        .map(|h| h.name.as_str())
        .collect();
    println!("  candidates: {}", eligible.join(", "));
    if eligible.is_empty() {
        println!("  nothing matches the required tags, so nothing would be placed");
    }
    if let Some(window) = &manifest.manifest.window {
        println!(
            "  window: {}",
            window
                .verdict(jiff::Timestamp::now())
                .unwrap_or_else(|error| error.to_string())
        );
    }
    if let Some(size) = &manifest.manifest.min_disk_avail {
        println!("  min_disk_avail: {size}");
    }
    if let Some(size) = &manifest.manifest.memory_max {
        println!("  memory_max: {size}");
    }
    if let Some(unattended) = &manifest.manifest.unattended {
        println!("  unattended: idle_hours = {}", unattended.idle_hours);
    }
    if let Some(evidence) = policy_plan {
        for excluded in &evidence.excluded {
            println!("  excluded {}: {}", excluded.host, excluded.reason);
        }
        for (index, names) in &evidence.rankings {
            println!("  ranked [{index}]: {}", names.join(", "));
        }
    }
    match manifest.manifest.prefer {
        Some(spacedeck::Prefer::Coolest) => println!(
            "  prefer: coolest — among equally free hosts, the one whose hottest GPU is \
             coolest; least-loaded where no GPU reports a temperature"
        ),
        Some(prefer) => println!("  prefer: {prefer} — among equally free hosts only"),
        None => {}
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
