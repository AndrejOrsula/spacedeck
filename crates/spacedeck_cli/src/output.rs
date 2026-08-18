//! Human-facing rendering. The machine-facing shapes live in
//! [`spacedeck::contract`] and are printed verbatim.

use spacedeck::contract::{fold_results, HostResult, HostStatus, StreamEvent, Summary};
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

/// Reports what the configuration describes and what is doubtful about it.
pub fn check(json: bool, config: &Config, inventory: &Inventory) {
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
    println!(
        "\nnot yet checked: capability probing (setsid, coreutils spellings, shared $HOME, \
         logind lingering). That is first-contact probing, and it needs the hosts."
    );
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
