//! One framed target exchange for a placement round.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use base64::Engine as _;

use crate::inventory::Host;
use crate::jobs::{HostContext, Occupancy};
use crate::launch;
use crate::recovery::{CapacityPolicy, GpuRecovery};
use crate::telemetry::{DiskPathSample, HostSample, Sampler};
use crate::transport::{ExecOutcome, Transport};

pub(crate) type Sections = BTreeMap<String, ExecOutcome>;

/// The sections [`script`] can add at the transport's per-exec ceiling:
/// occupancy, disk, foreign and sample. The exchange's output allowance
/// counts each of them at that ceiling.
const ORDINARY_SECTIONS: usize = 4;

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
        crate::transport::OUTPUT_CEILING_BYTES,
    );
    if !disk_paths.is_empty() {
        section(
            &mut script,
            "disk",
            &disk_script(disk_paths),
            crate::transport::OUTPUT_CEILING_BYTES,
        );
    }
    if host.strict_gpu {
        section(
            &mut script,
            "foreign",
            &launch::foreign_gpu_script(&context.state_root),
            crate::transport::OUTPUT_CEILING_BYTES,
        );
    }
    if let Some(deadline) = sample_deadline {
        section(
            &mut script,
            "sample",
            &crate::telemetry::sample_script(deadline),
            crate::transport::OUTPUT_CEILING_BYTES,
        );
    }
    let _ = writeln!(script, "printf '%s\\n' '{marker} sample_done'");
    if recover {
        script.push_str(&crate::recovery::placement_script());
    } else if sample_deadline.is_some() {
        // The sample is still in the capture file here. GPU inventory failure
        // has its own key, so it cannot masquerade as a measured card.
        script.push_str("if grep -q '^gpu=' \"$sd_frame_dir/output\"; then\n");
        script.push_str(&crate::recovery::placement_script());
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
    let (mut turn, cached) = if let Some(sampler) = sampler {
        sampler.prepare_placement(host).await
    } else {
        (None, None)
    };
    let fresh = sampler.is_some() && cached.is_none();
    let marker = format!("SD_PLACEMENT_{}", ulid::Ulid::generate());
    // The script also checks a fresh sample for newly discovered cards, so
    // CPU-only hosts do not run vendor recovery queries.
    let recover = host.gpus > 0
        || context.capabilities.gpu_count.is_some_and(|n| n > 0)
        || cached
            .as_ref()
            .is_some_and(|sample| !sample.gpus.is_empty());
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
                let parsed = ordinary_sample(host, Some(sections));
                if let Some(sampler) = sampler {
                    sampler.store_placement(host, &parsed, turn.take());
                }
                sample = Some(parsed);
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
        let failed = ordinary_sample(host, None);
        if let Some(sampler) = sampler {
            sampler.store_placement(host, &failed, turn.take());
        }
        sample = Some(failed);
    }
    let mut measured = host.clone();
    measured.gpus = sample.as_ref().filter(|s| !s.gpus.is_empty()).map_or(
        context.capabilities.gpu_count.unwrap_or(0).max(host.gpus),
        |s| u32::try_from(s.gpus.len()).unwrap_or(u32::MAX),
    );
    let recovery = if recover
        || measured.gpus > 0
        || sections
            .as_ref()
            .is_some_and(|s| s.contains_key("readiness"))
    {
        sections.as_ref().map_or_else(
            || GpuRecovery::unknown("placement recovery exchange did not complete"),
            |sections| crate::recovery::parse_placement(&measured, sections),
        )
    } else if context.capabilities.gpu_tool.is_some() && context.capabilities.gpu_count.is_none() {
        GpuRecovery::unknown("GPU count capability probe did not establish a count")
    } else {
        GpuRecovery::unsupported()
    };
    let policy = CapacityPolicy::for_host(host, recovery);
    if let Some(sample) = &mut sample {
        sample.capacity_policy = Some(Box::new(policy.clone()));
        if fresh && let Some(sampler) = sampler {
            sampler.record_fresh(sample).await;
        }
        if !disk_paths.is_empty() {
            (sample.disk_paths, sample.disk_path_errors) =
                disk_figures(sections.as_ref(), &disk_paths);
        }
    }
    Read {
        free: sections.as_ref().and_then(|s| free(host, s, policy)),
        sample,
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
        let _ = writeln!(script, "sd_disk_path {}", crate::render::sh_quote(path));
    }
    script
}

/// Reads [`disk_script`]'s answer. Every requested path must come back
/// measured; anything else is an error naming the path, so that admission
/// fails closed on it.
fn parse_disk(stdout: &str, requested: &[String]) -> (Vec<DiskPathSample>, Vec<String>) {
    let decode = |text: &str| {
        base64::engine::general_purpose::STANDARD
            .decode(text.trim())
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
    };
    let mut disks = Vec::new();
    let mut errors = Vec::new();
    for line in stdout.lines() {
        if let Some(value) = line.strip_prefix("disk_path=") {
            let mut fields = value.split(',');
            let measured = match (fields.next(), fields.next(), fields.next(), fields.next()) {
                (Some(path), Some(total), Some(available), None) => {
                    decode(path).zip(total.parse::<u64>().ok().zip(available.parse::<u64>().ok()))
                }
                _ => None,
            };
            match measured {
                Some((path, (total_kb, available_kb))) => disks.push(DiskPathSample {
                    path,
                    total_kb,
                    available_kb,
                }),
                None => errors.push(format!("malformed disk line {line:?}")),
            }
        } else if let Some(value) = line.strip_prefix("disk_path_error=") {
            match decode(value) {
                Some(path) => errors.push(format!("no filesystem figure for {path:?}")),
                None => errors.push(format!("malformed disk line {line:?}")),
            }
        }
    }
    for path in requested {
        let answered = disks.iter().any(|disk| &disk.path == path)
            || errors
                .iter()
                .any(|error| error.contains(&format!("{path:?}")));
        if !answered {
            errors.push(format!("no filesystem figure for {path:?}"));
        }
    }
    (disks, errors)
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
    let occupancy = sections.get("occupancy")?;
    if occupancy.exit != Some(0) || occupancy.truncated {
        return None;
    }
    let held = occupancy
        .stdout
        .lines()
        .filter_map(|line| line.trim().strip_prefix("slot=")?.parse::<u32>().ok())
        .collect();
    let mut free = Occupancy {
        held,
        capacity: policy.effective,
        capacity_policy: Some(policy),
    }
    .free();
    if host.strict_gpu && free > 0 {
        let foreign = sections.get("foreign")?;
        if foreign.exit != Some(0) || foreign.truncated {
            return None;
        }
        if launch::parse_foreign_gpu(&foreign.stdout) > 0 {
            free = 0;
        }
    }
    Some(free)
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
    if !output.ends_with('\n') || output.contains('\0') {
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
        let rest = line.strip_prefix(marker)?.strip_prefix(' ')?;
        let mut parts = rest.splitn(4, ' ');
        let name = parts.next()?;
        let exit = parts.next()?.parse::<i32>().ok()?;
        if !(0..=255).contains(&exit) {
            return None;
        }
        let truncated = match parts.next()? {
            "0" => false,
            "1" => true,
            _ => return None,
        };
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(parts.next()?)
            .ok()?;
        let outcome = ExecOutcome {
            exit: Some(exit),
            // Match the transport's text decoding. In particular, a vendor
            // cap may split a UTF-8 scalar; that section must retain its
            // truncation verdict rather than discard occupancy.
            stdout: String::from_utf8_lossy(&bytes).into_owned(),
            truncated,
            ..ExecOutcome::default()
        };
        if complete || sections.insert(name.to_owned(), outcome).is_some() {
            return None;
        }
    }
    complete.then_some(sections)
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
    let (send, mut receive) = tokio::sync::mpsc::channel(16);
    // Four ordinary sections (occupancy, disk, foreign, sample) retain their
    // existing per-exec ceiling. Five recovery sections retain OUTPUT_LIMIT.
    // Account for base64 plus framing instead of accidentally shrinking any
    // section's budget.
    let output_limit = (ORDINARY_SECTIONS * crate::transport::OUTPUT_CEILING_BYTES
        + 5 * crate::recovery::OUTPUT_LIMIT)
        .div_ceil(3)
        * 4
        + 4096;
    let exchange = transport.exec_streaming_with_limit(host, command, None, send, output_limit);
    tokio::pin!(exchange);
    let initial_deadline = sample_deadline.unwrap_or(crate::recovery::PROBE_DEADLINE);
    let deadline = tokio::time::sleep(initial_deadline);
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
                    if chunk.stream == crate::contract::Stream::Stdout && !sample_done {
                        remainder.push_str(&chunk.text);
                        if let Some(end) = remainder.find(&phase_end) {
                            let prefix = format!("{}{marker} done\n", &remainder[..end]);
                            if let Some(sections) = parse(&prefix, marker) {
                                ordinary(&sections);
                            }
                            sample_done = true;
                            remainder = String::new();
                            bounded = true;
                            deadline.as_mut().reset(tokio::time::Instant::now() + crate::recovery::PROBE_DEADLINE);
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
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn frames_preserve_newlines_status_and_truncation_without_accepting_partial_answers() {
        let text = "SD_TEST occupancy 0 0 c2xvdD0xCg==\nSD_TEST query 2 1 UmVzZXQK\nSD_TEST done\n";
        let sections = parse(text, "SD_TEST").unwrap();
        assert_eq!(sections["occupancy"].stdout, "slot=1\n");
        assert_eq!(sections["query"].exit, Some(2));
        assert!(sections["query"].truncated);
        assert!(parse(text.trim_end(), "SD_TEST").is_none());
        assert!(parse(&text.replace("SD_TEST done\n", ""), "SD_TEST").is_none());
        assert!(parse(&format!("{text}SD_TEST done\n"), "SD_TEST").is_none());
        assert!(parse(&text.replace("query 2 1", "occupancy 2 1"), "SD_TEST").is_none());
        let cut_scalar = parse("SD_TEST help 0 1 /w==\nSD_TEST done\n", "SD_TEST").unwrap();
        assert!(cut_scalar["help"].truncated);
        assert_eq!(cut_scalar["help"].stdout, "\u{fffd}");
    }

    #[test]
    fn the_output_allowance_counts_every_ordinary_section() {
        use crate::job::StateRoot;
        use crate::render::WireCommand;

        let host = Host {
            name: "every-section".to_owned(),
            addr: "unused.invalid".to_owned(),
            local: true,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 1,
            slots: 1,
            slots_explicit: true,
            strict_gpu: true,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        };
        let context = HostContext {
            capabilities: crate::capability::Capabilities::default(),
            state_root: StateRoot::under("/unused/state", "machine"),
            wire: WireCommand::default(),
        };
        let composed = script(
            &host,
            &context,
            "SD_EVERY",
            Some(Duration::from_secs(1)),
            true,
            &["~".to_owned()],
        );
        let at_ceiling = format!(" {} sd_", crate::transport::OUTPUT_CEILING_BYTES);
        let ordinary = composed
            .lines()
            .filter(|line| line.starts_with("sd_capture ") && line.contains(&at_ceiling))
            .count();
        assert_eq!(ordinary, ORDINARY_SECTIONS, "{composed}");
    }

    #[test]
    fn a_disk_path_costs_its_quoted_line_of_the_script() {
        let paths = [
            "~".to_owned(),
            "/it's here".to_owned(),
            String::new(),
            "a b/c".to_owned(),
        ];
        let lines: usize = paths
            .iter()
            .map(|path| crate::manifest::disk_line_bytes(path))
            .sum();
        assert_eq!(disk_script(&paths).len(), disk_script(&[]).len() + lines);
    }

    #[test]
    fn a_script_carrying_the_whole_disk_budget_fits_the_wire() {
        use crate::job::StateRoot;
        use crate::manifest::{DISK_PATHS_BUDGET, disk_line_bytes};
        use crate::render::{WIRE_ARG_CEILING, WireCommand};

        let host = Host {
            name: "every-section".to_owned(),
            addr: "unused.invalid".to_owned(),
            local: true,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 1,
            slots: 1,
            slots_explicit: true,
            strict_gpu: true,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        };
        // A state root at PATH_MAX, the one path the manifest does not pay for.
        let context = HostContext {
            capabilities: crate::capability::Capabilities::default(),
            state_root: StateRoot::under(&format!("/{}", "s".repeat(4000)), "machine"),
            wire: WireCommand::default(),
        };
        let mut paths = Vec::new();
        let mut spent = 0;
        loop {
            let path = format!("/{:0>250}", paths.len());
            spent += disk_line_bytes(&path);
            if spent > DISK_PATHS_BUDGET {
                break;
            }
            paths.push(path);
        }
        let marker = format!("SD_PLACEMENT_{}", ulid::Ulid::generate());
        let measure = |disk: &[String]| {
            script(
                &host,
                &context,
                &marker,
                Some(Duration::from_secs(1)),
                true,
                &measured_disk_paths(disk, &context),
            )
            .len()
            .div_ceil(3)
                * 4
        };
        let (bare, full) = (measure(&[]), measure(&paths));
        assert!(
            full <= WIRE_ARG_CEILING,
            "{full} encoded bytes with {} disk paths, {bare} without; ceiling {WIRE_ARG_CEILING}",
            paths.len()
        );
    }

    #[test]
    fn every_requested_disk_path_must_come_back_measured() {
        let encode = |path: &str| base64::engine::general_purpose::STANDARD.encode(path);
        let requested = ["~".to_owned(), "/state".to_owned(), "/gone".to_owned()];
        let stdout = format!(
            "disk_path={},900,700\ndisk_path_error={}\n",
            encode("~"),
            encode("/state")
        );
        let (disks, errors) = parse_disk(&stdout, &requested);
        assert_eq!(
            disks,
            [DiskPathSample {
                path: "~".to_owned(),
                total_kb: 900,
                available_kb: 700,
            }]
        );
        assert_eq!(
            errors,
            [
                "no filesystem figure for \"/state\"",
                "no filesystem figure for \"/gone\""
            ]
        );
        let (disks, errors) = parse_disk("disk_path=fn0,900\n", &[]);
        assert!(disks.is_empty());
        assert_eq!(errors.len(), 1, "{errors:?}");
    }

    /// The disk section run by dash: home-relative, missing and spaced paths
    /// are each measured on the filesystem that holds them.
    #[cfg(unix)]
    #[test]
    fn the_disk_section_measures_each_path_in_a_real_shell() {
        let home = spacedeck_test_support::scratch("placement-disk");
        std::fs::create_dir_all(home.join("a b")).unwrap();
        let spaced = home.join("a b").to_str().unwrap().to_owned();
        let requested = [
            "~".to_owned(),
            "~/not/made/yet".to_owned(),
            spaced,
            "relative/missing".to_owned(),
        ];
        let output = std::process::Command::new("/bin/dash")
            .arg("-c")
            .arg(disk_script(&requested))
            .env("HOME", &home)
            .current_dir(&home)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let (disks, errors) = parse_disk(&String::from_utf8(output.stdout).unwrap(), &requested);
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(
            disks
                .iter()
                .map(|disk| disk.path.as_str())
                .collect::<Vec<_>>(),
            requested.iter().map(String::as_str).collect::<Vec<_>>()
        );
        assert!(
            disks
                .iter()
                .all(|disk| disk.total_kb >= disk.available_kb && disk.total_kb > 0)
        );
        std::fs::remove_dir_all(&home).unwrap();
    }

    /// The composed exchange run by a real POSIX shell, through the same wire
    /// encoding the transport uses: the occupancy section reports the held
    /// slots, a failing section keeps its status, an over-long one is marked
    /// truncated, and the private frame directory is gone afterwards.
    #[cfg(unix)]
    #[test]
    fn the_composed_script_frames_real_shell_output() {
        use crate::job::StateRoot;
        use crate::render::WireCommand;

        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-placement-shell-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(base.join("state").to_str().unwrap(), "machine");
        for slot in ["0", "2"] {
            std::fs::create_dir_all(std::path::Path::new(root.path()).join("slots").join(slot))
                .unwrap();
        }
        let tmp = base.join("tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        let host = Host {
            name: "shell".to_owned(),
            addr: "unused.invalid".to_owned(),
            local: true,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 4,
            slots_explicit: true,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        };
        let context = HostContext {
            capabilities: crate::capability::Capabilities::default(),
            state_root: root.clone(),
            wire: WireCommand::default(),
        };
        let run = |script: &str| {
            let output = std::process::Command::new("sh")
                .arg("-c")
                .arg(WireCommand::default().render(script))
                .env("TMPDIR", &tmp)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap()
        };

        let composed = run(&script(&host, &context, "SD_SHELL", None, false, &[]));
        let sections = parse(&composed, "SD_SHELL").expect(&composed);
        assert_eq!(sections.keys().collect::<Vec<_>>(), ["occupancy"]);
        assert_eq!(sections["occupancy"].exit, Some(0));
        assert!(!sections["occupancy"].truncated);
        assert_eq!(sections["occupancy"].stdout, "slot=0\nslot=2\n");
        let policy = CapacityPolicy::for_host(&host, GpuRecovery::unsupported());
        assert_eq!(free(&host, &sections, policy), Some(2));

        let mut failing = prelude("SD_SHELL");
        section(&mut failing, "refused", "echo partial; exit 3", 64);
        section(&mut failing, "long", "printf '%s' 0123456789abcdef", 10);
        failing.push_str("printf '%s\\n' 'SD_SHELL done'\n");
        let sections = parse(&run(&failing), "SD_SHELL").unwrap();
        assert_eq!(sections["refused"].exit, Some(3));
        assert_eq!(sections["refused"].stdout, "partial\n");
        assert!(sections["long"].truncated);
        assert_eq!(sections["long"].stdout, "0123456789");

        assert!(
            std::fs::read_dir(&tmp).unwrap().next().is_none(),
            "the frame directory must be removed"
        );
        let _ = std::fs::remove_dir_all(base);
    }

    struct WaitingSample {
        ready: bool,
    }

    impl Transport for WaitingSample {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<ExecOutcome, crate::transport::TransportError>>
        {
            Box::pin(std::future::pending())
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            chunks: tokio::sync::mpsc::Sender<crate::transport::Chunk>,
        ) -> crate::transport::BoxFuture<'a, Result<ExecOutcome, crate::transport::TransportError>>
        {
            Box::pin(async move {
                if self.ready {
                    chunks
                        .send(crate::transport::Chunk {
                            stream: crate::contract::Stream::Stdout,
                            text: "SD_TEST sample_done\n".to_owned(),
                        })
                        .await
                        .unwrap();
                }
                std::future::pending().await
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_sample_phase_uses_its_own_deadline_and_zero_remains_unbounded() {
        let host = Host {
            name: "deadline".to_owned(),
            addr: "unused.invalid".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        };
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            run(
                &WaitingSample { ready: false },
                &host,
                "unused",
                "SD_TEST",
                Some(Duration::from_millis(20)),
                |_| {},
            ),
        )
        .await
        .unwrap();
        assert!(result.is_none());
        let result = tokio::time::timeout(
            Duration::from_millis(50),
            run(
                &WaitingSample { ready: false },
                &host,
                "unused",
                "SD_TEST",
                Some(Duration::ZERO),
                |_| {},
            ),
        )
        .await;
        assert!(result.is_err());
    }
    #[tokio::test(start_paused = true)]
    async fn a_missing_recovery_completion_keeps_the_ten_second_client_bound() {
        let host = Host {
            name: "deadline".to_owned(),
            addr: "unused.invalid".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 1,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        };
        let began = tokio::time::Instant::now();
        assert!(
            run(
                &WaitingSample { ready: true },
                &host,
                "unused",
                "SD_TEST",
                Some(Duration::ZERO),
                |_| {},
            )
            .await
            .is_none()
        );
        assert_eq!(began.elapsed(), crate::recovery::PROBE_DEADLINE);
    }
}
