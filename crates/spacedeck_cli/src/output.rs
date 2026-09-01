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
            let errors = fold.stderr.trim_end_matches('\n');
            if body.is_empty() && errors.is_empty() {
                println!("{label}:");
            } else {
                for line in body.lines() {
                    println!("{label}: {line}");
                }
            }
            // On stderr, so a pipeline reading stdout still gets only output,
            // and a person watching the terminal still gets told why.
            for line in errors.lines() {
                eprintln!("{label}: {line}");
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

    // Before the probe branch, deliberately. This compares two files and needs
    // no host, so it still answers under `--no-probe` — which is the state an
    // inventory is usually in when it is wrong.
    report_addr_drift(inventory);

    if probed.is_empty() {
        println!("\ncapabilities: not probed (--no-probe). Job support is unknown until they are.");
        return;
    }

    report_capabilities(inventory, probed);
}

/// Says where an inventory `addr` and `~/.ssh/config` disagree.
///
/// Before the capabilities section, and without needing one: this compares two
/// files, so it works on a fleet that cannot be reached at all — which is the
/// state an inventory is usually in when it is wrong.
fn report_addr_drift(inventory: &Inventory) {
    let path = crate::config_file::default_ssh_config();
    let Ok(text) = std::fs::read_to_string(&path) else {
        return;
    };
    let ssh = spacedeck::ssh::SshConfigFile::parse(&text);
    let drift: Vec<(String, String)> = inventory
        .hosts()
        .iter()
        .filter_map(|host| addr_drift(host, &ssh).map(|note| (host.name.clone(), note)))
        .collect();
    if drift.is_empty() {
        return;
    }
    println!("\nagainst {}:", path.display());
    for (host, note) in drift {
        println!("  ! {host}: {note}");
    }
}

/// The per-host capability listing, and where the inventory disagrees with it.
fn report_capabilities(inventory: &Inventory, probed: &[HostCapabilities]) {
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
        for drift in inventory
            .get(&entry.host)
            .zip(entry.capabilities.as_ref())
            .map(|(host, caps)| inventory_drift(host, caps))
            .unwrap_or_default()
        {
            println!("      ! {drift}");
        }
    }
}

/// Where an inventory `addr` disagrees with `~/.ssh/config`.
///
/// 04 makes `~/.ssh/config` authoritative for *how* to connect — an alias
/// carries the `User`, `Port`, `IdentityFile` and `ProxyJump` a host needs —
/// and an inventory `addr` is the name handed to it. Two ways that goes wrong,
/// both of which have happened here by hand:
///
///   * **The addr is the alias's `HostName` rather than the alias.** It
///     connects, so nothing looks broken, and every setting the alias carried
///     is silently dropped. `fieldnode-1` was written where `fieldnode` was
///     meant, and the alias's `User` and `Port` went with it.
///   * **The addr is a bare name that matches nothing.** No alias, no dots, so
///     it goes to the resolver as typed and fails at connect time with a
///     message about DNS rather than about a typo.
///
/// No network. This compares two files, which is why it runs under `--no-probe`
/// too — the case it exists for is a fleet you cannot reach yet.
fn addr_drift(host: &spacedeck::Host, ssh: &spacedeck::ssh::SshConfigFile) -> Option<String> {
    let addr = host.addr.as_str();
    let is_alias = ssh
        .entries
        .iter()
        .any(|entry| entry.patterns.iter().any(|p| p == addr));
    if is_alias {
        return None;
    }

    // The alias whose `HostName` this addr is. Wildcard patterns are skipped:
    // `Host *-cluster` is a set of settings rather than a name to connect to.
    let shadowed = ssh.entries.iter().find(|entry| {
        entry.hostname.as_deref() == Some(addr)
            && entry.patterns.iter().any(|p| !p.contains('*') && p != addr)
    });
    if let Some(entry) = shadowed {
        let alias = entry
            .patterns
            .iter()
            .find(|p| !p.contains('*'))
            .cloned()
            .unwrap_or_default();
        return Some(format!(
            "addr = {addr:?} is what ~/.ssh/config resolves {alias:?} to; using {alias:?} \
             instead keeps that block's User, Port and ProxyJump"
        ));
    }

    // A dotted name or an address is something a resolver can be asked about.
    // A bare word is not, unless ssh_config knows it.
    let resolvable = addr.contains('.') || addr.parse::<std::net::IpAddr>().is_ok();
    if resolvable {
        return None;
    }
    Some(format!(
        "addr = {addr:?} is neither an ~/.ssh/config alias nor a resolvable name, so it \
         reaches DNS exactly as typed"
    ))
}

/// Where the inventory disagrees with the machine it describes.
///
/// The architecture says capacity "remains client-side belief" — the slot mutex enforces
/// exclusivity per index, so a client claiming `slots/3` on a one-GPU host is
/// permitted — and then names `config check` as "what keeps inventories
/// honest". It was not: the check printed the inventory's own numbers back,
/// which is a listing rather than a check. These are the comparisons it can
/// actually make.
///
/// Reported rather than refused. An inventory is edited by a person who may
/// know something the probe does not — a card that is about to be fitted, a
/// host being reinstalled — and this is a check they asked to run.
fn inventory_drift(
    host: &spacedeck::Host,
    caps: &spacedeck::capability::Capabilities,
) -> Vec<String> {
    let mut out = Vec::new();
    let readable = caps
        .gpu_tool
        .as_deref()
        .is_some_and(spacedeck::telemetry::gpu_tool_is_readable);

    match caps.gpu_count {
        Some(found) => {
            if host.gpus != found {
                out.push(format!(
                    "inventory says gpus = {}, the host reports {found}",
                    host.gpus
                ));
            }
            // The hazard the architecture names by example. More slots than cards is not
            // wrong by itself — several jobs can share a card, and a GPU-less
            // host uses slots as plain concurrency — but on a host that has
            // GPUs it is worth saying out loud.
            if found > 0 && host.slots > found {
                out.push(format!(
                    "inventory says slots = {}, which is more than the {found} GPU(s) here; jobs will share cards",
                    host.slots
                ));
            }
        }
        None if host.gpus > 0 && !readable => {
            // Absent because the vendor tool is one spacedeck cannot query, or
            // because there is no tool at all. Saying "you claim GPUs and I
            // found none" would be wrong in the first case.
            out.push(format!(
                "inventory says gpus = {}, and this host's GPUs cannot be counted from here",
                host.gpus
            ));
        }
        None => {}
    }
    out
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

/// What a telemetry sweep found, before any filter narrowed it.
///
/// `status --free` and `gpus` both show a subset of what they asked, and the
/// exit code has to describe the asking rather than the subset: "no host passed
/// the filter" and "no host answered" are different answers and the CLI spec's exit table
/// gives them different codes.
#[derive(Clone, Copy)]
pub struct Sweep {
    /// Hosts the sweep touched.
    pub total: usize,
    /// How many of them could not be reached.
    pub unreachable: usize,
}

impl Sweep {
    /// Counts a sweep before it is filtered.
    pub fn of(samples: &[HostSample]) -> Self {
        Self {
            total: samples.len(),
            unreachable: samples.iter().filter(|s| !s.reachable).count(),
        }
    }

    /// The sweep's exit code, per the CLI spec's table.
    pub fn exit_code(self) -> spacedeck::contract::ExitCode {
        use spacedeck::contract::ExitCode;
        if self.unreachable == 0 {
            ExitCode::Success
        } else if self.unreachable == self.total {
            ExitCode::TotalFailure
        } else {
            ExitCode::PartialFailure
        }
    }
}

/// Prints one JSON envelope.
pub fn envelope(body: &serde_json::Value) {
    println!("{body}");
}

/// Renders the plan tokens still waiting to be confirmed.
///
/// The token is printed in full because revoking one means typing it back, and
/// the summary is printed because a token is not the thing a person recognises
/// — "run rm -rf on 8 hosts" is.
pub fn plans(json: bool, plans: &[spacedeck::plan::Plan], store: &std::path::Path) {
    let now = spacedeck::plan::now_secs();
    if json {
        envelope(&serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "plans list",
            "store": store.display().to_string(),
            "plans": plans.iter().map(|plan| serde_json::json!({
                "token": plan.token,
                "action": plan.action,
                "summary": plan.summary,
                "hosts": plan.hosts,
                "minted_at": plan.minted_at,
                "expires_at": plan.expires_at,
                "expires_in_secs": plan.expires_at.saturating_sub(now),
            })).collect::<Vec<_>>(),
            "summary": { "total": plans.len() },
        }));
        return;
    }

    if plans.is_empty() {
        println!("no plan is waiting to be confirmed ({})", store.display());
        return;
    }
    for plan in plans {
        println!(
            "{}  {}  expires in {}s",
            plan.token,
            plan.action,
            plan.expires_at.saturating_sub(now)
        );
        println!("  {}", plan.summary);
    }
    println!(
        "{} plan(s) in {}; revoke one with `spacedeck plans revoke <token>`",
        plans.len(),
        store.display()
    );
}

/// Renders the fleet snapshot, or its GPU-focused twin.
pub fn status(json: bool, samples: &[HostSample], gpus_only: bool, swept: Sweep) {
    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": swept.unreachable == 0,
            "command": if gpus_only { "gpus" } else { "status" },
            "hosts": samples,
            "summary": {
                // The sweep, not the rows: a filter that kept nothing must not
                // report a fleet of zero hosts, all of them fine.
                "total": swept.total,
                "reachable": swept.total - swept.unreachable,
                "unreachable": swept.unreachable,
                "shown": samples.len(),
            }
        });
        println!("{body}");
        return;
    }

    if samples.is_empty() {
        if swept.unreachable > 0 {
            println!(
                "no hosts matched ({} of {} unreachable)",
                swept.unreachable, swept.total
            );
        } else {
            println!("no hosts matched");
        }
        return;
    }

    if gpus_only {
        println!("HOST           #   GPU                            MEMORY   UTIL  TEMP  PROCS");
        for s in samples {
            if !s.reachable {
                // Kept deliberately: nothing was established about this host,
                // so it is not one of the GPU-less hosts the view omits.
                println!(
                    "{:<14} {:<12} {}",
                    s.host,
                    "unreachable",
                    s.error.as_deref().unwrap_or("")
                );
                continue;
            }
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

/// Prints every host-set expression the inventory accepts, one per line.
///
/// Plain lines rather than a table, and no `--json` variant: the caller is a
/// shell completion, and the format that suits it is the format `for h in $(…)`
/// also wants. Sorted within each kind and deduplicated, because a tag on
/// twenty hosts is one thing to type.
pub fn host_sets(inventory: &Inventory) {
    let mut names: Vec<&str> = inventory.hosts().iter().map(|h| h.name.as_str()).collect();
    names.sort_unstable();
    for name in names {
        println!("{name}");
    }

    let mut groups: Vec<&str> = inventory.group_names().collect();
    groups.sort_unstable();
    for group in groups {
        println!("@{group}");
    }

    let mut tags: Vec<&str> = inventory
        .hosts()
        .iter()
        .flat_map(|h| h.tags.iter().map(String::as_str))
        .collect();
    tags.sort_unstable();
    tags.dedup();
    for tag in tags {
        println!("%{tag}");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::inventory_drift;

    fn host(gpus: u32, slots: u32) -> spacedeck::Host {
        spacedeck::Host {
            name: "h".to_owned(),
            addr: "h".to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus,
            slots,
            strict_gpu: false,
            path: None,
            state_root: None,
        }
    }

    fn caps(tool: Option<&str>, count: Option<u32>) -> spacedeck::capability::Capabilities {
        let mut c = spacedeck::capability::Capabilities::parse("uname=Linux x86_64\nnproc=8\n");
        c.gpu_tool = tool.map(ToOwned::to_owned);
        c.gpu_count = count;
        c
    }

    const SSH: &str = "\
Host fieldnode
    HostName fieldnode-1
    User alice
    Port 2222

Host edge
    HostName edge

Host *-cluster
    User bob
    Port 8022
";

    fn with_addr(addr: &str) -> spacedeck::Host {
        let mut h = host(0, 1);
        h.addr = addr.to_owned();
        h
    }

    #[test]
    fn an_alias_is_what_an_addr_should_be() {
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        assert!(super::addr_drift(&with_addr("fieldnode"), &ssh).is_none());
        assert!(super::addr_drift(&with_addr("edge"), &ssh).is_none());
        // A dotted name or an address is something a resolver can answer for,
        // whether or not ssh_config has heard of it.
        assert!(super::addr_drift(&with_addr("nas.example.invalid"), &ssh).is_none());
        assert!(super::addr_drift(&with_addr("192.0.2.1"), &ssh).is_none());
    }

    #[test]
    fn writing_the_hostname_instead_of_the_alias_loses_the_alias() {
        // The mistake made here by hand: `fieldnode-1` connects, so nothing
        // looks broken, and the alias's User and Port go quietly missing.
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        let note = super::addr_drift(&with_addr("fieldnode-1"), &ssh).unwrap();
        assert!(note.contains("fieldnode"), "{note}");
        assert!(note.contains("User, Port and ProxyJump"), "{note}");
    }

    #[test]
    fn a_bare_name_that_matches_nothing_is_named_as_such() {
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        let note = super::addr_drift(&with_addr("typo"), &ssh).unwrap();
        assert!(note.contains("reaches DNS exactly as typed"), "{note}");
    }

    #[test]
    fn a_wildcard_block_is_settings_rather_than_a_name() {
        // `Host *-cluster` carries a User and a Port for a family of aliases.
        // It is not something to suggest connecting to.
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        let note = super::addr_drift(&with_addr("hpc1-cluster"), &ssh);
        assert!(
            note.is_some_and(|n| n.contains("reaches DNS")),
            "a wildcard must not be offered as an alias to use"
        );
    }

    #[test]
    fn an_inventory_that_matches_the_machine_says_nothing() {
        assert!(inventory_drift(&host(2, 2), &caps(Some("nvidia"), Some(2))).is_empty());
        // A GPU-less host uses slots as plain concurrency, so four slots and no
        // cards is an ordinary configuration rather than a discrepancy.
        assert!(inventory_drift(&host(0, 4), &caps(Some("none"), Some(0))).is_empty());
    }

    #[test]
    fn a_stale_gpu_count_is_named() {
        let drift = inventory_drift(&host(4, 4), &caps(Some("nvidia"), Some(1)));
        assert!(drift.iter().any(|d| d.contains("gpus = 4")), "{drift:?}");
        assert!(drift.iter().any(|d| d.contains("reports 1")), "{drift:?}");
    }

    #[test]
    fn more_slots_than_cards_is_the_hazard_03_names_by_example() {
        // "a client with a stale inventory claiming `slots/3` on a 1-GPU host
        // is permitted" — the mutex enforces exclusivity per index and has no
        // opinion about how many indices there are.
        let drift = inventory_drift(&host(1, 3), &caps(Some("nvidia"), Some(1)));
        assert!(drift.iter().any(|d| d.contains("slots = 3")), "{drift:?}");
        assert!(drift.iter().any(|d| d.contains("share cards")), "{drift:?}");
    }

    #[test]
    fn a_vendor_we_cannot_count_is_not_reported_as_zero_gpus() {
        // The difference between "you claim GPUs and there are none" and "you
        // claim GPUs and I cannot count them" is the whole reason the probe
        // reports the tool separately from the number.
        let drift = inventory_drift(&host(2, 2), &caps(Some("rocm"), None));
        assert_eq!(drift.len(), 1, "{drift:?}");
        assert!(drift[0].contains("cannot be counted"), "{drift:?}");
    }
}
