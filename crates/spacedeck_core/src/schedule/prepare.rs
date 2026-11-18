//! Submission preparation: reading, overriding, expanding and resolving a
//! manifest before anything is placed.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::manifest::Manifest;

use super::{PlacementScope, PrepareError, Prepared, PreparedGang, PreparedSubmission, placement};
use crate::gang::GangPlan;
use crate::inventory::Limits;
use crate::manifest::{AxisValue, ManifestKind};

/// Reads, overrides, expands and resolves a manifest, and decides nothing else.
///
/// The `on` override lands on the manifest *before* expansion, never beside it:
/// `expand` copies `manifest.on` onto every planned job and placement then
/// filters candidates by that copy, so an override applied only to the host
/// lookup widens the candidate list and is filtered straight back out. That
/// bug shipped once, in one face, and it sends work to the wrong machine —
/// which is why the ordering lives here now rather than in three places that
/// each have to remember it.
///
/// A `[job]` block's own `on` is deliberately left alone: `--on` overrides
/// *the manifest's* host set, and a job that names its own machine is the
/// narrower statement.
///
/// # Errors
///
/// [`PrepareError`], one variant per stage.
pub fn prepare_submit(
    text: &str,
    on: Option<&str>,
    max_parallel: Option<usize>,
    limits: &Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<Prepared, PrepareError> {
    prepare_submit_with(text, on, &[], max_parallel, limits, hosts_for)
}

/// [`prepare_submit`], with axis overrides.
///
/// The overrides are applied before expansion and *before* the stored text is
/// taken, so what the targets keep is the manifest that ran rather than the
/// one it was narrowed from. A `resume` reads that copy, and resuming a
/// one-seed run into a five-seed sweep would be the surprise this avoids.
///
/// # Errors
///
/// As [`prepare_submit`], plus [`PrepareError::Parse`] for an axis the
/// manifest does not have — refused by name, because an override that silently
/// added an axis would run the sweep the operator was narrowing away from.
pub fn prepare_submit_with(
    text: &str,
    on: Option<&str>,
    axes: &[(String, Vec<AxisValue>)],
    max_parallel: Option<usize>,
    limits: &Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<Prepared, PrepareError> {
    let (manifest, text) = manifest_with_overrides(text, on, axes)?;
    let expression = manifest.manifest.on.clone();
    let planned = manifest
        .expand(limits.max_jobs_per_manifest)
        .map_err(|e| PrepareError::Expand(e.to_string()))?;
    let manifest_hosts = hosts_for(&expression).map_err(PrepareError::Hosts)?;
    let PlacementScope { hosts, host_sets } =
        placement::resolve_job_host_sets(&planned, &manifest_hosts, &expression, hosts_for)
            .map_err(PrepareError::Hosts)?;
    Ok(Prepared {
        max_parallel: bounded_parallelism(max_parallel, &manifest, limits),
        manifest,
        planned,
        hosts,
        host_sets,
        expression,
        text,
        limits: limits.clone(),
    })
}

/// Parses a manifest, applies overrides and serializes the effective text.
fn manifest_with_overrides(
    text: &str,
    on: Option<&str>,
    axes: &[(String, Vec<AxisValue>)],
) -> Result<(Manifest, String), PrepareError> {
    let mut manifest = Manifest::from_toml(text).map_err(|e| PrepareError::Parse(e.to_string()))?;
    if let Some(on) = on {
        on.clone_into(&mut manifest.manifest.on);
    }
    for (axis, values) in axes {
        manifest
            .set_axis(axis, values.clone())
            .map_err(|e| PrepareError::Parse(e.to_string()))?;
    }
    // Re-serialised rather than patched whenever the command line narrowed
    // something: the document the targets store is the one that was planned,
    // and there is one place that turns a manifest into TOML.
    //
    // `on` is included for the reason `--set` is. `resume` reads the stored
    // text and takes its `on` from it, so a submit narrowed to one host that
    // stored the manifest's original expression would be resumed across every
    // host that expression matches — a narrowing that survives only until the
    // next verb is not a narrowing.
    let text = if on.is_some() || !axes.is_empty() {
        toml::to_string(&manifest).map_err(|e| {
            PrepareError::Parse(format!("could not write the narrowed manifest: {e}"))
        })?
    } else {
        text.to_owned()
    };
    Ok((manifest, text))
}

/// Reads, overrides and prepares either a matrix or a gang.
///
/// This is the shared kind-dispatch seam for CLI, HTTP and MCP callers. Matrix
/// preparation keeps the existing expansion and per-job host resolution.
/// Gang preparation builds a `crate::gang::GangPlan` and resolves every
/// rank-specific host expression without performing target I/O.
///
/// # Errors
///
/// `PrepareError` for parsing, expansion, host resolution or gang planning.
pub fn prepare_submission(
    text: &str,
    on: Option<&str>,
    max_parallel: Option<usize>,
    limits: &Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<PreparedSubmission, PrepareError> {
    prepare_submission_with(text, on, &[], max_parallel, limits, hosts_for)
}

/// `prepare_submission`, with matrix axis overrides.
///
/// Overrides are applied before the kind branch, so the stored text and all
/// planning facts describe the same effective manifest on every face.
///
/// # Errors
///
/// Returns [`PrepareError`] when parsing, expansion, host resolution, or gang
/// planning fails.
pub fn prepare_submission_with(
    text: &str,
    on: Option<&str>,
    axes: &[(String, Vec<AxisValue>)],
    max_parallel: Option<usize>,
    limits: &Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<PreparedSubmission, PrepareError> {
    let mut manifest = Manifest::from_toml(text).map_err(|e| PrepareError::Parse(e.to_string()))?;
    if let Some(on) = on {
        on.clone_into(&mut manifest.manifest.on);
    }
    for (axis, values) in axes {
        manifest
            .set_axis(axis, values.clone())
            .map_err(|e| PrepareError::Parse(e.to_string()))?;
    }

    if manifest.manifest.kind == ManifestKind::Matrix {
        let effective_text =
            text_with_overrides(&manifest, text, on.is_some() || !axes.is_empty())?;
        return prepare_submit_with(&effective_text, None, &[], max_parallel, limits, hosts_for)
            .map(PreparedSubmission::Matrix);
    }

    let effective_text = text_with_overrides(&manifest, text, on.is_some() || !axes.is_empty())?;
    manifest
        .validate()
        .map_err(|e| PrepareError::Expand(e.to_string()))?;
    if !axes.is_empty() {
        return Err(PrepareError::Expand(
            "gang submissions cannot carry matrix axis overrides".to_owned(),
        ));
    }
    let plan =
        GangPlan::from_manifest(&manifest).map_err(|e| PrepareError::Expand(e.to_string()))?;
    if usize::try_from(plan.workers).unwrap_or(usize::MAX) > limits.max_jobs_per_manifest {
        return Err(PrepareError::Expand(format!(
            "gang {:?} has {} workers, above max_jobs_per_manifest {}",
            manifest.manifest.name, plan.workers, limits.max_jobs_per_manifest
        )));
    }
    let expression = manifest.manifest.on.clone();
    let hosts = hosts_for(&expression).map_err(PrepareError::Hosts)?;
    let mut host_sets = BTreeMap::new();
    host_sets.insert(
        expression.clone(),
        hosts.iter().map(|host| host.name.clone()).collect(),
    );
    for rank in &plan.ranks {
        if let Some(expression) = rank.on.as_deref() {
            let matched = hosts_for(expression).map_err(PrepareError::Hosts)?;
            host_sets.insert(
                expression.to_owned(),
                matched.iter().map(|host| host.name.clone()).collect(),
            );
        }
    }
    let max_parallel = bounded_parallelism(max_parallel, &manifest, limits);
    Ok(PreparedSubmission::Gang(PreparedGang {
        manifest,
        plan,
        hosts,
        host_sets,
        expression,
        max_parallel,
        text: effective_text,
        limits: limits.clone(),
    }))
}

fn text_with_overrides(
    manifest: &Manifest,
    original: &str,
    changed: bool,
) -> Result<String, PrepareError> {
    if changed {
        toml::to_string(manifest)
            .map_err(|e| PrepareError::Parse(format!("could not write the narrowed manifest: {e}")))
    } else {
        Ok(original.to_owned())
    }
}

/// A manifest may lower the configured cap but never raise it.
///
/// A blast-radius limit that a submitted file can widen is not a limit.
pub(super) fn bounded_parallelism(
    requested: Option<usize>,
    manifest: &Manifest,
    limits: &Limits,
) -> usize {
    requested
        .or(manifest.manifest.max_parallel)
        .unwrap_or(limits.max_running_per_manifest)
        .min(limits.max_running_per_manifest)
        .max(1)
}
