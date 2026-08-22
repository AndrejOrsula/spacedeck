//! Human-facing rendering. The machine-facing shapes live in
//! [`spacedeck::contract`] and are printed verbatim.

use spacedeck::capability::{HostCapabilities, JobSupport};
use spacedeck::contract::{fold_results, HostResult, HostStatus, StreamEvent, Summary};
use spacedeck::telemetry::HostSample;
use spacedeck::{Config, Host, Inventory};

/// Prints per-host results, folding identical answers unless told not to.
pub fn human(results: &[HostResult], no_fold: bool) {
    if no_fold {
        for r in results {
            print_one(&r.host, r);
        }
    } else {
        // Only hosts that actually ran take part in folding. An unreachable
        // host has no output, and folding it in would print a row of hosts with
        // nothing after the colon — which reads as "they answered with
        // silence" rather than "they never answered".
        let ran: Vec<HostResult> = results
            .iter()
            .filter(|r| r.status != HostStatus::Unreachable)
            .cloned()
            .collect();
        for fold in fold_results(&ran) {
            let label = fold.label();
            let body = fold.output.trim_end_matches('\n');
            if body.is_empty() {
                println!("{label}:");
            } else {
                for line in body.lines() {
                    println!("{label}: {line}");
                }
            }
        }
        // Reasons never fold: why a host was unreachable is specific to it.
        for r in results {
            if r.status == HostStatus::Unreachable {
                if let Some(err) = &r.error {
                    eprintln!("{}: {err}", r.host);
                }
            }
        }
    }

    let summary = Summary::of(results);
    eprintln!(
        "{} host(s): {} ok, {} failed, {} unreachable",
        summary.total, summary.ok, summary.failed, summary.unreachable
    );
}

fn print_one(label: &str, r: &HostResult) {
    for line in r.stdout.trim_end_matches('\n').lines() {
        println!("{label}: {line}");
    }
    for line in r.stderr.trim_end_matches('\n').lines() {
        eprintln!("{label}: {line}");
    }
    if let Some(err) = &r.error {
        eprintln!("{label}: {err}");
    }
}

/// Prints one NDJSON event.
pub fn stream_event(event: &StreamEvent) {
    match serde_json::to_string(event) {
        Ok(text) => println!("{text}"),
        Err(e) => eprintln!("spacedeck: could not serialise an event: {e}"),
    }
}

/// Prints what a run would do, without doing it.
pub fn plan(json: bool, hosts: &[Host], argv: &[String], rendered: &str) {
    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "run",
            "plan": {
                "hosts": hosts.iter().map(|h| &h.name).collect::<Vec<_>>(),
                "argv": argv,
                "wire_command": rendered,
            }
        });
        println!("{body}");
        return;
    }
    println!("would run on {} host(s):", hosts.len());
    for h in hosts {
        println!("  {} ({})", h.name, h.addr);
    }
    println!("argv (each element is one argument, never re-split):");
    for (i, a) in argv.iter().enumerate() {
        println!("  [{i}] {a:?}");
    }
    println!("wire command:\n  {rendered}");
}

/// Says what `env_passthrough` will and will not carry.
///
/// The architecture promises both of these are said here rather than discovered from a job
/// that ran for six hours and logged nowhere: which names are not set on this
/// machine, and that a forwarded value is plaintext at rest on the target.
fn report_env_passthrough(config: &Config) {
    if config.defaults.env_passthrough.is_empty() {
        return;
    }

    println!(
        "\nenv_passthrough: {}",
        config.defaults.env_passthrough.join(", ")
    );
    // The architecture promises both of these are said here rather than discovered from a
    // job that ran for six hours and logged nowhere.
    let missing = spacedeck::env::missing(&config.defaults.env_passthrough);
    if missing.is_empty() {
        println!("      all set in this environment.");
    } else {
        println!(
            "      not set here, so jobs will run without them: {}",
            missing.join(", ")
        );
    }
    println!(
        "      a forwarded value is plaintext at rest in the job directory for the \
         retention window,"
    );
    println!(
        "      so keep the state directory out of every sync profile — and note that a \
         shared $HOME puts it on the wire."
    );
}

/// Reports what the configuration describes and what is doubtful about it.
pub fn check(json: bool, config: &Config, inventory: &Inventory, probed: &[HostCapabilities]) {
    let hosts = inventory.hosts();
    let gpu_hosts = hosts.iter().filter(|h| h.gpus > 0).count();
    let no_exec = hosts.iter().filter(|h| h.is_no_exec()).count();
    let total_slots: u32 = hosts.iter().map(|h| h.slots).sum();
    let groups: Vec<&str> = inventory.group_names().collect();
    let missing_peer: Vec<&str> = hosts
        .iter()
        .filter(|h| h.peer_addr.is_none() && !h.is_no_exec())
        .map(|h| h.name.as_str())
        .collect();

    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "config check",
            "inventory": {
                "hosts": hosts.len(),
                "gpu_hosts": gpu_hosts,
                "no_exec_hosts": no_exec,
                "total_slots": total_slots,
                "groups": groups,
                "hosts_without_peer_addr": missing_peer,
            },
            "limits": config.limits,
            "probed": probed,
        });
        println!("{body}");
        return;
    }

    println!("inventory: {} host(s), {total_slots} slot(s)", hosts.len());
    println!("  with GPUs:  {gpu_hosts}");
    println!("  no-exec:    {no_exec} (visible to sync, refused by run/submit)");
    println!(
        "  groups:     {}",
        if groups.is_empty() {
            "none".to_owned()
        } else {
            groups.join(", ")
        }
    );
    if hosts.len() > config.limits.max_hosts_per_op {
        println!(
            "\nwarning: limits.max_hosts_per_op = {} is below the fleet size of {}, so @all \
             will be refused by default",
            config.limits.max_hosts_per_op,
            hosts.len()
        );
    }
    if !missing_peer.is_empty() {
        println!(
            "\nnote: {} host(s) have no peer_addr, so gang rendezvous would fall back to addr: {}",
            missing_peer.len(),
            missing_peer.join(", ")
        );
        println!(
            "      addr says how this client connects; peers may need a different route entirely."
        );
    }

    report_env_passthrough(config);

    if probed.is_empty() {
        println!("\ncapabilities: not probed (--no-probe). Job support is unknown until they are.");
        return;
    }

    println!("\ncapabilities (first contact):");
    for entry in probed {
        match (&entry.capabilities, &entry.jobs) {
            (Some(caps), Some(jobs)) => {
                let label = match jobs {
                    JobSupport::Supported => "jobs: supported",
                    JobSupport::Degraded => "jobs: degraded",
                    JobSupport::Unsupported => "jobs: unsupported",
                };
                println!(
                    "  {:<16} {:<22} {label}{}",
                    entry.host,
                    caps.uname,
                    caps.gpu_tool
                        .as_deref()
                        .filter(|g| *g != "none")
                        .map(|g| format!("  gpu: {g}"))
                        .unwrap_or_default()
                );
            }
            _ => println!(
                "  {:<16} unreachable: {}",
                entry.host,
                entry.error.as_deref().unwrap_or("unknown reason")
            ),
        }
        for warning in &entry.warnings {
            println!("      - {warning}");
        }
    }
}

/// Lists inventory hosts.
pub fn hosts(json: bool, hosts: &[Host]) {
    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "config hosts",
            "hosts": hosts,
        });
        println!("{body}");
        return;
    }
    for h in hosts {
        let tags = if h.tags.is_empty() {
            String::new()
        } else {
            format!("  [{}]", h.tags.join(","))
        };
        println!(
            "{:<16} {:<28} slots={} gpus={}{}",
            h.name, h.addr, h.slots, h.gpus, tags
        );
    }
}

/// Renders the fleet snapshot, or its GPU-focused twin.
pub fn status(json: bool, samples: &[HostSample], gpus_only: bool) {
    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": samples.iter().all(|s| s.reachable),
            "command": if gpus_only { "gpus" } else { "status" },
            "hosts": samples,
            "summary": {
                "total": samples.len(),
                "reachable": samples.iter().filter(|s| s.reachable).count(),
                "unreachable": samples.iter().filter(|s| !s.reachable).count(),
            }
        });
        println!("{body}");
        return;
    }

    if samples.is_empty() {
        println!("no hosts matched");
        return;
    }

    if gpus_only {
        println!("HOST           #   GPU                            MEMORY   UTIL  TEMP  PROCS");
        for s in samples {
            for gpu in &s.gpus {
                println!(
                    "{:<14} {:<3} {:<26} {:>4}/{:<5} {:>5}% {:>4}C  {}",
                    s.host,
                    gpu.index,
                    truncate(&gpu.name, 26),
                    gpu.memory_used_mb,
                    gpu.memory_total_mb,
                    gpu.utilization_pct,
                    gpu.temperature_c,
                    s.gpu_processes
                );
            }
        }
        return;
    }

    println!("HOST           REACH            LOAD    MEM  DISKFREE  SLOTS  GPU");
    for s in samples {
        if !s.reachable {
            println!(
                "{:<14} {:<12} {}",
                s.host,
                "unreachable",
                s.error.as_deref().unwrap_or("")
            );
            continue;
        }
        let load = s
            .load
            .map_or_else(|| "-".to_owned(), |l| format!("{:.2}", l[0]));
        let mem = s
            .memory_used_pct()
            .map_or_else(|| "-".to_owned(), |p| format!("{p}%"));
        let disk = s
            .disk_available_kb
            .map_or_else(|| "-".to_owned(), human_kib);
        let gpu = if s.gpus.is_empty() {
            "-".to_owned()
        } else {
            format!(
                "{}x {} ({} proc)",
                s.gpus.len(),
                truncate(&s.gpus[0].name, 20),
                s.gpu_processes
            )
        };
        let age = if s.age_ms > 0 {
            format!(" (cached {}ms)", s.age_ms)
        } else {
            String::new()
        };
        println!(
            "{:<14} {:<12} {:>8} {:>6} {:>9} {:>6}  {gpu}{age}",
            s.host, "ok", load, mem, disk, s.slots
        );
    }
}

fn truncate(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_owned();
    }
    text.chars()
        .take(width.saturating_sub(1))
        .collect::<String>()
        + "…"
}

/// Renders kibibytes the way an operator reads them.
fn human_kib(kb: u64) -> String {
    const UNITS: [(&str, u64); 4] = [
        ("T", 1024 * 1024 * 1024),
        ("G", 1024 * 1024),
        ("M", 1024),
        ("K", 1),
    ];
    for (suffix, factor) in UNITS {
        if kb >= factor {
            #[allow(clippy::cast_precision_loss)]
            let value = kb as f64 / factor as f64;
            return format!("{value:.0}{suffix}");
        }
    }
    format!("{kb}K")
}
