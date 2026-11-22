//! One framed target exchange for a placement round.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use base64::Engine as _;

use crate::contract::Stream;
use crate::inventory::Host;
use crate::jobs::{HostContext, Occupancy};
use crate::recovery::{CapacityPolicy, GpuRecovery};
use crate::telemetry::{CacheGeneration, DiskPathSample, HostSample, Sampler};
use crate::transport::{ExecOutcome, Transport};
use crate::{launch, recovery, render, telemetry, transport};
use base64::engine::general_purpose;
use std::sync::Arc;
use tokio::sync::{OwnedMutexGuard, mpsc};
use tokio::time;
use tokio::time::Instant;
use ulid::Ulid;

pub(crate) type Sections = BTreeMap<String, ExecOutcome>;

/// The sections [`script`] can add at the transport's per-exec ceiling:
/// occupancy, disk, foreign, runner and sample. The exchange's output allowance
/// counts each of them at that ceiling.
const ORDINARY_SECTIONS: usize = 5;

pub(crate) struct Read {
    pub free: Option<u32>,
    pub sample: Option<HostSample>,
}

fn script(
    host: &Host,
    context: &HostContext,
    marker: &str,
    sample_deadline: Option<Duration>,
    recover: bool,
    disk_paths: &[String],
) -> String {
    let mut script = prelude(marker);
    section(
        &mut script,
        "occupancy",
        &launch::occupancy_script(&context.state_root),
        transport::OUTPUT_CEILING_BYTES,
    );
    if !disk_paths.is_empty() {
        section(
            &mut script,
            "disk",
            &disk_script(disk_paths),
            transport::OUTPUT_CEILING_BYTES,
        );
    }
    if host.strict_gpu {
        section(
            &mut script,
            "foreign",
            &launch::foreign_gpu_script(&context.state_root),
            transport::OUTPUT_CEILING_BYTES,
        );
    }
    if host.strict_runner {
        section(
            &mut script,
            "runner",
            launch::BUSY_RUNNER_SCRIPT,
            transport::OUTPUT_CEILING_BYTES,
        );
    }
    if let Some(deadline) = sample_deadline {
        section(
            &mut script,
            "sample",
            &telemetry::sample_script(deadline),
            transport::OUTPUT_CEILING_BYTES,
        );
    }
    let _ = writeln!(script, "printf '%s\\n' '{marker} sample_done'");
    if recover {
        script.push_str(&recovery::placement_script());
    } else if sample_deadline.is_some() {
        // The sample is still in the capture file here. GPU inventory failure
        // has its own key, so it cannot masquerade as a measured card.
        script.push_str("if grep -q '^gpu=' \"$sd_frame_dir/output\"; then\n");
        script.push_str(&recovery::placement_script());
        script.push_str("fi\n");
    }
    let _ = writeln!(script, "printf '%s\\n' '{marker} done'");
    script
}

/// `disk_paths` are the manifest's job paths; when any is given, the
/// host's state root is measured too. Their figures go on the returned sample
/// only, never into the sampler's shared cache, because they belong to this
/// manifest.
pub(crate) async fn read(
    transport: &dyn Transport,
    host: &Host,
    context: &HostContext,
    sampler: Option<&Sampler>,
    disk_paths: &[String],
) -> Read {
    let (mut turn, cached, generation) = if let Some(sampler) = sampler {
        sampler.prepare_placement(host).await
    } else {
        (None, None, None)
    };
    let fresh = sampler.is_some() && cached.is_none();
    let marker = format!("SD_PLACEMENT_{}", Ulid::generate());
    // The script also checks a fresh sample for newly discovered cards, so
    // CPU-only hosts do not run vendor recovery queries.
    let recover = needs_recovery(host, context, cached.as_ref());
    let sample_deadline = sampler.filter(|_| fresh).map(Sampler::deadline);
    let disk_paths = measured_disk_paths(disk_paths, context);
    let command = context.wire.render(&script(
        host,
        context,
        &marker,
        sample_deadline,
        recover,
        &disk_paths,
    ));
    let mut sample = cached;
    let sections = {
        let mut ordinary = |sections: &Sections| {
            if fresh && sample.is_none() {
                sample = Some(stored_sample(
                    host,
                    Some(sections),
                    sampler,
                    &mut turn,
                    generation.as_ref(),
                ));
            }
        };
        let sections = run(
            transport,
            host,
            &command,
            &marker,
            sample_deadline,
            &mut ordinary,
        )
        .await;
        if let Some(sections) = &sections {
            ordinary(sections);
        }
        sections
    };
    if fresh && sample.is_none() {
        sample = Some(stored_sample(
            host,
            None,
            sampler,
            &mut turn,
            generation.as_ref(),
        ));
    }
    let mut measured = host.clone();
    measured.gpus = measured_gpus(host, context, sample.as_ref());
    let recovery = placement_recovery(recover, &measured, context, sections.as_ref());
    let policy = CapacityPolicy::for_host(host, recovery);
    if let Some(sample) = &mut sample {
        finish_sample(
            sample,
            &policy,
            sampler.filter(|_| fresh),
            sections.as_ref(),
            &disk_paths,
        )
        .await;
    }
    Read {
        free: sections.as_ref().and_then(|s| free(host, s, policy)),
        sample,
    }
}

/// Whether the exchange runs GPU recovery: the host has or had cards.
fn needs_recovery(host: &Host, context: &HostContext, cached: Option<&HostSample>) -> bool {
    host.gpus > 0
        || context.capabilities.gpu_count.is_some_and(|n| n > 0)
        || cached.is_some_and(|sample| !sample.gpus.is_empty())
}

/// The ordinary sample from `sections`, stored in the sampler's cache when
/// there is one.
fn stored_sample(
    host: &Host,
    sections: Option<&Sections>,
    sampler: Option<&Sampler>,
    turn: &mut Option<OwnedMutexGuard<()>>,
    generation: Option<&Arc<CacheGeneration>>,
) -> HostSample {
    let parsed = ordinary_sample(host, sections);
    if let Some(sampler) = sampler {
        sampler.store_placement(host, &parsed, turn.take(), generation);
    }
    parsed
}

/// The GPU count placement measures: the sample's cards when it saw any,
/// else the larger of the probed and configured counts.
fn measured_gpus(host: &Host, context: &HostContext, sample: Option<&HostSample>) -> u32 {
    sample.filter(|s| !s.gpus.is_empty()).map_or(
        context.capabilities.gpu_count.unwrap_or(0).max(host.gpus),
        |s| u32::try_from(s.gpus.len()).unwrap_or(u32::MAX),
    )
}

/// The host's GPU recovery state from the exchange, or why there is none.
fn placement_recovery(
    recover: bool,
    measured: &Host,
    context: &HostContext,
    sections: Option<&Sections>,
) -> GpuRecovery {
    if recover || measured.gpus > 0 || sections.is_some_and(|s| s.contains_key("readiness")) {
        sections.map_or_else(
            || GpuRecovery::unknown("placement recovery exchange did not complete"),
            |sections| recovery::parse_placement(measured, sections),
        )
    } else if context.capabilities.gpu_tool.is_some() && context.capabilities.gpu_count.is_none() {
        GpuRecovery::unknown("GPU count capability probe did not establish a count")
    } else {
        GpuRecovery::unsupported()
    }
}

/// Attaches the capacity policy and disk figures to the returned sample,
/// recording a fresh one in the ring.
async fn finish_sample(
    sample: &mut HostSample,
    policy: &CapacityPolicy,
    fresh_sampler: Option<&Sampler>,
    sections: Option<&Sections>,
    disk_paths: &[String],
) {
    sample.capacity_policy = Some(Box::new(policy.clone()));
    if let Some(sampler) = fresh_sampler {
        sampler.record_fresh(sample).await;
    }
    if !disk_paths.is_empty() {
        (sample.disk_paths, sample.disk_path_errors) = disk_figures(sections, disk_paths);
    }
}

/// The paths a placement read measures: the manifest's own and, when there
/// is any, the host's state root, sorted and without duplicates.
fn measured_disk_paths(disk_paths: &[String], context: &HostContext) -> Vec<String> {
    let mut paths = disk_paths.to_vec();
    if !paths.is_empty() {
        paths.push(context.state_root.path().to_owned());
        paths.sort();
        paths.dedup();
    }
    paths
}

/// The figures for `disk_paths` from the `disk` section, or one error naming
/// the section when it did not complete.
fn disk_figures(
    sections: Option<&Sections>,
    disk_paths: &[String],
) -> (Vec<DiskPathSample>, Vec<String>) {
    match sections.and_then(|s| s.get("disk")) {
        Some(out) if out.exit == Some(0) && !out.truncated => parse_disk(&out.stdout, disk_paths),
        _ => (
            Vec::new(),
            vec!["placement disk section did not complete".to_owned()],
        ),
    }
}

/// Measures the filesystem holding each path, one `disk_path=` line apiece.
///
/// A leading `~` is the target account's home. A path that does not exist
/// yet is measured at its nearest existing ancestor, because that is where it
/// would be created; a relative path is taken from the login directory, as
/// the launch's `cd` takes it. Paths travel base64-encoded so that commas and
/// newlines in them cannot break the line format.
fn disk_script(paths: &[String]) -> String {
    let mut script = String::from(
        r#"sd_disk_path() {
  case "$1" in
    '~') sd_probe=$HOME ;;
    '~/'*) sd_probe=$HOME/${1#??} ;;
    /*) sd_probe=$1 ;;
    *) sd_probe=./$1 ;;
  esac
  while [ ! -e "$sd_probe" ]; do
    case "$sd_probe" in
      */*) sd_probe=${sd_probe%/*}; [ -n "$sd_probe" ] || sd_probe=/ ;;
      *) sd_probe=. ;;
    esac
  done
  sd_values=$(df -P -k "$sd_probe" 2>/dev/null | awk 'NR == 2 { print $2 "," $4 }')
  sd_path64=$(printf '%s' "$1" | base64 | tr -d '\n')
  case "$sd_values" in
    [0-9]*,[0-9]*) printf 'disk_path=%s,%s\n' "$sd_path64" "$sd_values" ;;
    *) printf 'disk_path_error=%s\n' "$sd_path64" ;;
  esac
}
"#,
    );
    for path in paths {
        let _ = writeln!(script, "sd_disk_path {}", render::sh_quote(path));
    }
    script
}

/// Reads [`disk_script`]'s answer. Every requested path must come back
/// measured; anything else is an error naming the path, so that admission
/// fails closed on it.
fn parse_disk(stdout: &str, requested: &[String]) -> (Vec<DiskPathSample>, Vec<String>) {
    let mut disks = Vec::new();
    let mut errors = Vec::new();
    for line in stdout.lines() {
        if let Some(value) = line.strip_prefix("disk_path=") {
            match parse_disk_figure(value) {
                Some(disk) => disks.push(disk),
                None => errors.push(format!("malformed disk line {line:?}")),
            }
        } else if let Some(value) = line.strip_prefix("disk_path_error=") {
            match decode_disk_path(value) {
                Some(path) => errors.push(format!("no filesystem figure for {path:?}")),
                None => errors.push(format!("malformed disk line {line:?}")),
            }
        }
    }
    note_unanswered_paths(requested, &disks, &mut errors);
    (disks, errors)
}

/// Adds an error for every requested path the answer neither measured nor
/// named.
fn note_unanswered_paths(requested: &[String], disks: &[DiskPathSample], errors: &mut Vec<String>) {
    for path in requested {
        let answered = disks.iter().any(|disk| &disk.path == path)
            || errors
                .iter()
                .any(|error| error.contains(&format!("{path:?}")));
        if !answered {
            errors.push(format!("no filesystem figure for {path:?}"));
        }
    }
}

/// A base64 path from [`disk_script`], when it decodes to UTF-8.
fn decode_disk_path(text: &str) -> Option<String> {
    general_purpose::STANDARD
        .decode(text.trim())
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
}

/// One `disk_path=` value: the base64 path, total and available KiB.
fn parse_disk_figure(value: &str) -> Option<DiskPathSample> {
    let mut fields = value.split(',');
    let (path, (total_kb, available_kb)) =
        match (fields.next(), fields.next(), fields.next(), fields.next()) {
            (Some(path), Some(total), Some(available), None) => decode_disk_path(path)
                .zip(total.parse::<u64>().ok().zip(available.parse::<u64>().ok())),
            _ => None,
        }?;
    Some(DiskPathSample {
        path,
        total_kb,
        available_kb,
    })
}

fn ordinary_sample(host: &Host, sections: Option<&Sections>) -> HostSample {
    match sections.and_then(|s| s.get("sample")) {
        Some(out) if out.exit == Some(0) && !out.truncated => HostSample::parse(host, &out.stdout),
        _ => HostSample::unreachable(
            host,
            "placement telemetry section did not complete".to_owned(),
        ),
    }
}

fn free(host: &Host, sections: &Sections, policy: CapacityPolicy) -> Option<u32> {
    let held = clean_stdout(sections, "occupancy")?
        .lines()
        .filter_map(|line| line.trim().strip_prefix("slot=")?.parse::<u32>().ok())
        .collect();
    let free = Occupancy {
        held,
        capacity: policy.effective,
        capacity_policy: Some(policy),
    }
    .free();
    Some(if free > 0 && foreign_work(host, sections)? {
        0
    } else {
        free
    })
}

/// Whether work outside spacedeck occupies a host that refuses to share with
/// it. `None` means a section this host needs gave no answer.
fn foreign_work(host: &Host, sections: &Sections) -> Option<bool> {
    Some(
        (host.strict_gpu && launch::parse_foreign_gpu(clean_stdout(sections, "foreign")?) > 0)
            || (host.strict_runner && !clean_stdout(sections, "runner")?.trim().is_empty()),
    )
}

/// A section's output when it exited cleanly inside its cap. Anything else is
/// missing evidence, which the design treats as an excluded host.
fn clean_stdout<'a>(sections: &'a Sections, name: &str) -> Option<&'a str> {
    let section = sections.get(name)?;
    (section.exit == Some(0) && !section.truncated).then_some(section.stdout.as_str())
}

/// Captures section status independently of its output cap. The producer
/// writes its status beside the capped pipe, so `head` cannot hide a failed
/// vendor query. Base64 preserves trailing newlines and prevents
/// vendor text from impersonating a frame. Files live only in a private
/// temporary directory, never in operator state.
pub(crate) fn prelude(marker: &str) -> String {
    format!(
        r#"
umask 077
sd_frame_dir=$(mktemp -d "${{TMPDIR:-/tmp}}/spacedeck-placement.XXXXXXXX") || exit 1
trap 'rm -rf "$sd_frame_dir" || exit 1; [ ! -e "$sd_frame_dir" ] || exit 1' EXIT
trap 'exit 1' HUP INT TERM
sd_capture() {{
  sd_frame_name=$1
  sd_frame_limit=$2
  shift 2
  rm -f "$sd_frame_dir/status" || exit 1
  {{ ( "$@" ); printf '%s\n' "$?" > "$sd_frame_dir/status"; }} 2>/dev/null |
    head -c "$((sd_frame_limit + 1))" > "$sd_frame_dir/output" || exit 1
  sd_frame_exit=$(cat "$sd_frame_dir/status") || exit 1
  sd_frame_truncated=0
  [ "$(wc -c < "$sd_frame_dir/output")" -le "$sd_frame_limit" ] || sd_frame_truncated=1
  printf '{marker} %s %s %s ' "$sd_frame_name" "$sd_frame_exit" "$sd_frame_truncated"
  head -c "$sd_frame_limit" "$sd_frame_dir/output" | base64 | tr -d '\n'
  printf '\n'
}}
"#
    )
}

pub(crate) fn section(script: &mut String, name: &str, body: &str, limit: usize) {
    let _ = writeln!(
        script,
        "sd_{name}() {{\n{body}\n}}\nsd_capture {name} {limit} sd_{name}"
    );
}

pub(crate) fn parse(output: &str, marker: &str) -> Option<Sections> {
    if !is_complete_text(output) {
        return None;
    }
    let mut sections = Sections::new();
    let mut complete = false;
    for line in output.lines() {
        if line == format!("{marker} done") {
            if complete {
                return None;
            }
            complete = true;
            continue;
        }
        if line == format!("{marker} sample_done") {
            continue;
        }
        let (name, outcome) = parse_section_line(line, marker)?;
        if complete || sections.insert(name.to_owned(), outcome).is_some() {
            return None;
        }
    }
    complete.then_some(sections)
}

/// Whether exchange output ends in a newline and holds no NUL.
fn is_complete_text(output: &str) -> bool {
    output.ends_with('\n') && !output.contains('\0')
}

/// A frame's exit status (0 to 255) and truncation flag (`0` or `1`).
fn parse_frame_status(exit: &str, truncated: &str) -> Option<(i32, bool)> {
    let exit = exit.parse::<i32>().ok()?;
    if !(0..=255).contains(&exit) {
        return None;
    }
    let truncated = match truncated {
        "0" => false,
        "1" => true,
        _ => return None,
    };
    Some((exit, truncated))
}

/// One `{marker} name exit truncated base64` frame line as its section.
fn parse_section_line<'a>(line: &'a str, marker: &str) -> Option<(&'a str, ExecOutcome)> {
    let rest = line.strip_prefix(marker)?.strip_prefix(' ')?;
    let mut parts = rest.splitn(4, ' ');
    let name = parts.next()?;
    let (exit, truncated) = parse_frame_status(parts.next()?, parts.next()?)?;
    let bytes = general_purpose::STANDARD.decode(parts.next()?).ok()?;
    let outcome = ExecOutcome {
        exit: Some(exit),
        // Match the transport's text decoding. In particular, a vendor
        // cap may split a UTF-8 scalar; that section must retain its
        // truncation verdict rather than discard occupancy.
        stdout: String::from_utf8_lossy(&bytes).into_owned(),
        truncated,
        ..ExecOutcome::default()
    };
    Some((name, outcome))
}

/// The optional sample has the sampler's deadline, followed by recovery's
/// own ten-second client budget. Streaming keeps the budgets separate
/// and leaves the recovery observation freshest at placement.
pub(crate) async fn run(
    transport: &dyn Transport,
    host: &Host,
    command: &str,
    marker: &str,
    sample_deadline: Option<Duration>,
    mut ordinary: impl FnMut(&Sections),
) -> Option<Sections> {
    let (send, mut receive) = mpsc::channel(16);
    // Five ordinary sections (occupancy, disk, foreign, runner, sample) retain
    // their existing per-exec ceiling. Five recovery sections retain OUTPUT_LIMIT.
    // Account for base64 plus framing instead of accidentally shrinking any
    // section's budget.
    let output_limit = (ORDINARY_SECTIONS * transport::OUTPUT_CEILING_BYTES
        + 5 * recovery::OUTPUT_LIMIT)
        .div_ceil(3)
        * 4
        + 4096;
    let exchange = transport.exec_streaming_with_limit(host, command, None, send, output_limit);
    tokio::pin!(exchange);
    let initial_deadline = sample_deadline.unwrap_or(recovery::PROBE_DEADLINE);
    let deadline = time::sleep(initial_deadline);
    tokio::pin!(deadline);
    let mut bounded = !initial_deadline.is_zero();
    let mut remainder = String::new();
    let phase_end = format!("{marker} sample_done\n");
    let mut sample_done = false;
    let mut receiving = true;
    loop {
        tokio::select! {
            result = &mut exchange => {
                let out = result.ok()?;
                return (out.exit == Some(0) && !out.truncated)
                    .then(|| parse(&out.stdout, marker)).flatten();
            }
            chunk = receive.recv(), if receiving => {
                if let Some(chunk) = chunk {
                    if chunk.stream == Stream::Stdout && !sample_done {
                        remainder.push_str(&chunk.text);
                        if let Some(end) = remainder.find(&phase_end) {
                            let prefix = format!("{}{marker} done\n", &remainder[..end]);
                            if let Some(sections) = parse(&prefix, marker) {
                                ordinary(&sections);
                            }
                            sample_done = true;
                            remainder = String::new();
                            bounded = true;
                            deadline.as_mut().reset(Instant::now() + recovery::PROBE_DEADLINE);
                        }
                        if remainder.len() > output_limit {
                            return None;
                        }
                    }
                } else {
                    receiving = false;
                }
            }
            () = &mut deadline, if bounded => return None,
        }
    }
}

#[cfg(test)]
#[path = "placement_read/tests.rs"]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
