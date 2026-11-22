//! Gang admission: free capacity per host, the rank-to-host map and admission refusals.

use super::plan;
use super::plan::preview_error;
use crate::error::CliError;
use spacedeck::contract::ErrorCode;
use spacedeck::gang::{Admission, GangPlan};
use spacedeck::jobs::{JobClient, JobClientError};
use spacedeck::manifest::{JobPreview, Manifest};
use spacedeck::recovery::CapacityPolicy;
use spacedeck::{Host, contract, manifest};

/// A fresh capacity policy observed while preparing a gang plan.
///
/// This stays a presentation sidecar. Admission still receives the existing
/// `(Host, free_slots)` tuples, and execution's core report remains unchanged.
#[derive(Debug, Clone)]
pub(super) struct CapacityObservation {
    host: String,
    policy: CapacityPolicy,
}

/// A stable key for one matrix point.
/// Prints the rank-to-host map and the peer addresses before anything launches.
///
/// The peer map is printed *before* launch on purpose. A wrong peer address
/// does not fail — the gang starts and hangs at rendezvous, and the design guarantees
/// spacedeck cannot see why — so this is the last moment anyone can notice.
pub(super) fn show_admission(
    cli: &crate::Cli,
    manifest: &Manifest,
    plan: &GangPlan,
    admission: &Admission,
    capacity_policies: Option<&[CapacityObservation]>,
    is_plan: bool,
    run_id: Option<&str>,
) -> Result<(), CliError> {
    let previews = plan
        .command_previews()
        .map_err(|error| preview_error(&error))?;
    // Reuse the core's endpoint formatter so an IPv6 peer is shown as
    // `[addr]:port`, exactly as the launched ranks receive it.
    let coord = admission
        .rendezvous(&manifest.manifest.name, 0, None)
        .get("coord")
        .cloned()
        .unwrap_or_else(|| format!("{}:{}", admission.coord_addr, admission.coord_port));
    if cli.json {
        let mut body = serde_json::json!({
            "schema": contract::SCHEMA,
            "ok": true,
            "command": "submit",
            "kind": "gang",
            "gang": manifest.manifest.name,
            "run_id": run_id,
            "world_size": admission.world_size,
            "asked_for": plan.workers,
            "coord": coord,
            "peers": admission.peers,
            "assignments": admission.assignments.iter().map(|a| serde_json::json!({
                "rank": a.rank,
                "host": a.host,
                "local_rank": a.local_rank,
                "slots": a.slots,
            })).collect::<Vec<_>>(),
            "jobs": previews.iter().map(plan::preview_json).collect::<Vec<_>>(),
            "sync_before": manifest.manifest.sync_before,
            "sync_after": manifest.manifest.sync_after,
        });
        annotate_admission_json(&mut body, is_plan, capacity_policies);
        println!("{body}");
        return Ok(());
    }
    print_admission_run(run_id, is_plan);
    println!(
        "gang {} — {} rank(s) admitted of {} asked for",
        manifest.manifest.name, admission.world_size, plan.workers
    );
    for assignment in &admission.assignments {
        println!(
            "  rank {:>2} -> {:<12} local_rank={} slots={}",
            assignment.rank, assignment.host, assignment.local_rank, assignment.slots
        );
    }
    if let Some(policies) = capacity_policies {
        for observation in policies {
            println!("  {}", capacity_observation_line(observation));
        }
    }
    println!("  coord {coord}");
    println!("  peers {}", admission.peers.join(", "));
    print_admission_work(manifest, &previews);
    Ok(())
}

/// Marks a `--plan` answer as such and adds the capacity each host was
/// sampled at, when that was sampled.
fn annotate_admission_json(
    body: &mut serde_json::Value,
    is_plan: bool,
    capacity_policies: Option<&[CapacityObservation]>,
) {
    if is_plan {
        body["plan"] = serde_json::json!(true);
        body["run_id_status"] = serde_json::json!("proposed");
    }
    if let Some(policies) = capacity_policies {
        body["capacity_policies"] = serde_json::json!(
            policies
                .iter()
                .map(|observation| serde_json::json!({
                    "host": &observation.host,
                    "policy": &observation.policy,
                }))
                .collect::<Vec<_>>()
        );
    }
}

/// The run line heading a human admission, proposed under `--plan`.
fn print_admission_run(run_id: Option<&str>, is_plan: bool) {
    if let Some(run_id) = run_id {
        if is_plan {
            println!("proposed run {run_id}");
        } else {
            println!("run {run_id}");
        }
    }
}

/// The commands the ranks would run and the syncs around them.
fn print_admission_work(manifest: &Manifest, previews: &[JobPreview]) {
    if !previews.is_empty() {
        println!("  commands:");
        let mut commands = String::new();
        manifest::append_command_previews(&mut commands, previews);
        print!("{commands}");
    }
    // The matrix plan has always named these, and `--plan` promises "exactly
    // what would happen": a plan that omits a file transfer to every host does
    // not keep that promise.
    if !manifest.manifest.sync_before.is_empty() {
        println!(
            "  first, sync: {} (and the submit stops if one fails)",
            manifest.manifest.sync_before.join(", ")
        );
    }
    if !manifest.manifest.sync_after.is_empty() {
        println!(
            "  afterwards, sync: {} (when --drain sees the last rank finish)",
            manifest.manifest.sync_after.join(", ")
        );
    }
}

/// Formats one plan-time capacity observation without classifying it in the
/// CLI. The recovery module owns the state; this line only exposes its facts,
/// including an unknown diagnostic and an explicit-slot warning.
fn capacity_observation_line(observation: &CapacityObservation) -> String {
    let state = serde_json::to_value(observation.policy.recovery.state)
        .ok()
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .unwrap_or_else(|| {
            format!("{:?}", &observation.policy.recovery.state).to_ascii_lowercase()
        });
    let mut line = format!(
        "capacity {} slots={}/{} recovery={state}",
        observation.host, observation.policy.effective, observation.policy.configured
    );
    if let Some(warning) = observation.policy.warning.as_deref() {
        line.push_str("; warning: ");
        line.push_str(warning);
    }
    if let Some(error) = observation.policy.recovery.error.as_deref() {
        line.push_str("; diagnostic: ");
        line.push_str(error);
    }
    let reasons: Vec<&str> = observation
        .policy
        .recovery
        .cards
        .iter()
        .flat_map(|card| card.reasons.iter().map(String::as_str))
        .collect();
    if !reasons.is_empty() {
        line.push_str("; recovery detail: ");
        line.push_str(&reasons.join(", "));
    }
    line
}

/// An admission refusal, with the network's share of the blame attached.
///
/// When *no* candidate answered, the refusal is not about the manifest at all,
/// and it is classified as the transport failure it is: exit 3,
/// `code: unreachable`, `retryable: true`, and `host` when there was exactly
/// one. Exit 2 told an agent to change its input while the sentence said the
/// network was to blame. With some hosts answering the placement is a real
/// capacity answer from the ones that did, and stays the usage refusal.
pub(super) fn admission_failure(refusal: &str, unreachable: &[&str], total: usize) -> CliError {
    if unreachable.is_empty() {
        return CliError::usage(refusal.to_owned());
    }
    let message = format!(
        "{refusal}\n  {} of {total} candidate host(s) could not be reached and so counted as \
         having no free slots: {}. That is a network answer, not a capacity one.",
        unreachable.len(),
        unreachable.join(", ")
    );
    if unreachable.len() < total {
        return CliError::usage(message);
    }
    let error = CliError::total_failure(message)
        .with_code(ErrorCode::Unreachable)
        .with_retryable(true);
    match unreachable {
        [host] => error.with_host((*host).to_owned()),
        _ => error,
    }
}

/// Says when an admission succeeded against less than the whole fleet.
///
/// Placement would have differed had those hosts answered, which matters most
/// under `--plan`: the reader is about to decide something from this map.
pub(super) fn warn_about_unreachable(cli: &crate::Cli, unreachable: &[&str]) {
    if unreachable.is_empty() || cli.json {
        return;
    }
    eprintln!(
        "warning: {} candidate host(s) could not be reached and contributed no capacity: {}",
        unreachable.len(),
        unreachable.join(", ")
    );
}

/// One host candidate and its observed free slot count.
#[derive(Debug, Clone)]
pub(super) struct GangCandidate {
    /// Target host record.
    pub(super) host: Host,
    /// Observed free slots on that host.
    pub(super) free_slots: u32,
}

/// Partitioned host-probe outcome for gang admission.
#[derive(Debug)]
pub(super) struct GangCandidates<'h> {
    /// Hosts paired with their free slot counts.
    pub(super) candidates: Vec<GangCandidate>,
    /// Names of unreachable hosts.
    pub(super) unreachable: Vec<&'h str>,
    /// Capacity policies reported by answering hosts.
    pub(super) capacity_policies: Vec<CapacityObservation>,
    /// Hosts refused due to identity mismatch.
    pub(super) refused: Vec<JobClientError>,
}

/// Free capacity per host, the hosts that could not be asked, and the hosts
/// that are not the machine their entry pins.
///
/// An unreachable host contributes no capacity rather than failing the
/// admission: it is simply not a candidate this round. Which is right, and is
/// not the same thing as a host that answered and had no room — so the two are
/// kept apart, because "only 0 of 2 ranks could be placed" read as a verdict on
/// the gang when it was a verdict on the network. An identity mismatch is
/// neither, and is no candidate at all.
pub(super) async fn gang_candidates<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    concurrency: usize,
) -> GangCandidates<'h> {
    let mut candidates = Vec::with_capacity(hosts.len());
    let mut unreachable = Vec::new();
    let mut capacity_policies = Vec::new();
    let mut refused = Vec::new();
    let seen = super::for_each_host(hosts, concurrency, move |host| async move {
        client.occupancy(host).await
    })
    .await;
    for (host, occupancy) in hosts.iter().zip(seen) {
        let free_slots = match occupancy {
            Ok(occupancy) => {
                let free_slots = occupancy.free();
                if let Some(policy) = occupancy.capacity_policy {
                    capacity_policies.push(CapacityObservation {
                        host: host.name.clone(),
                        policy,
                    });
                }
                free_slots
            }
            Err(error @ JobClientError::IdentityMismatch { .. }) => {
                refused.push(error);
                continue;
            }
            Err(_) => {
                unreachable.push(host.name.as_str());
                0
            }
        };
        candidates.push(GangCandidate {
            host: host.clone(),
            free_slots,
        });
    }
    GangCandidates {
        candidates,
        unreachable,
        capacity_policies,
        refused,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
