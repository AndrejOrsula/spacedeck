#[test]
#[cfg(feature = "system")]
fn the_documented_ntfy_line_delivers_one_post_per_terminal_transition() {
    // The recipe in `docs/reference/configuration.md`, run against a
    // listener on this machine standing in for ntfy. Skipped, not failed,
    // where there is no `curl` to run it with.
    if Command::new("curl").arg("--version").output().is_err() {
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/fleet", listener.local_addr().unwrap());
    let argv: Vec<String> = [
        "curl",
        "-fsS",
        "-H",
        "Title: {job_id} on {host}",
        "-d",
        "{status}",
        &url,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let reader = thread::spawn(move || {
        use std::io::{Read as _, Write as _};
        let mut requests = Vec::new();
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap();
            requests.push(String::from_utf8_lossy(&buf[..n]).into_owned());
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
        }
        requests
    });
    for (job, status) in [("sd-01A", "exited:0"), ("sd-01B", "killed")] {
        assert!(
            super::fire_hook(
                &argv,
                &[
                    ("job_id", job),
                    ("host", "queue1"),
                    ("tag", ""),
                    ("status", status)
                ],
            )
            .is_none()
        );
    }
    let mut requests = reader.join().unwrap();
    requests.sort();
    assert_eq!(requests.len(), 2);
    for (request, (job, status)) in requests
        .iter()
        .zip([("sd-01A", "exited:0"), ("sd-01B", "killed")])
    {
        assert!(request.starts_with("POST /fleet "), "{request}");
        assert!(
            request.contains(&format!("Title: {job} on queue1")),
            "{request}"
        );
        assert!(request.ends_with(status), "{request}");
    }
}

/// A substituted value is data, not template.
#[cfg(feature = "system")]
#[test]
fn a_hook_value_containing_a_placeholder_is_not_expanded_again() {
    let vars = [("host", "edge"), ("tag", "{status}"), ("status", "exited")];
    assert_eq!(
        super::expand_hook("{tag} on {host}: {status}", &vars),
        "{status} on edge: exited"
    );
    assert_eq!(super::expand_hook("{nope} {", &vars), "{nope} {");
}

#[cfg(feature = "system")]
use super::Reservation;
use super::{
    ExpectedIdentity, Inventory, InventoryError, LocalIdentity, NO_EXEC_TAG, Weekday, duration_str,
};
use crate::hostset::{Allowlist, HostCatalog, HostSet};
#[cfg(feature = "system")]
use std::net::TcpListener;
#[cfg(feature = "system")]
use std::process::Command;
use std::slice;
#[cfg(feature = "system")]
use std::thread;
use std::time::Duration;

const SAMPLE: &str = r#"
[defaults]
max_concurrent = 8
connect_timeout = "10s"

[limits]
max_hosts_per_op = 32

[hosts.edge]
addr = "edge"
tags = ["gpu", "x86_64", "work"]
gpus = 1

[hosts."queue[1-3]"]
addr = "queue[1-3].tailnet.ts.net"
peer_addr = "192.0.2.[1-3]"
tags = ["gpu", "aarch64", "queue"]
gpus = 1

[hosts.nas]
addr = "nas.example.invalid"
tags = ["storage"]
slots = 2

[hosts.hpc1-cluster]
tags = ["no-exec", "hpc"]

[groups]
queues = ["queue[1-3]"]
work = ["edge"]
"#;

fn sample() -> Inventory {
    Inventory::from_toml(SAMPLE).unwrap().1
}

#[test]
fn a_rangeset_host_key_expands_into_one_host_each() {
    let inv = sample();
    assert!(inv.get("queue1").is_some());
    assert!(inv.get("queue3").is_some());
    assert!(inv.get("queue4").is_none());
}

#[test]
fn addresses_expand_in_lockstep_with_host_names() {
    let inv = sample();
    assert_eq!(inv.get("queue2").unwrap().addr, "queue2.tailnet.ts.net");
    assert_eq!(
        inv.get("queue2").unwrap().peer_addr.as_deref(),
        Some("192.0.2.2")
    );
}

#[test]
fn a_host_without_an_address_addresses_itself_by_name() {
    let inv = sample();
    assert_eq!(inv.get("hpc1-cluster").unwrap().addr, "hpc1-cluster");
}

#[test]
fn local_hosts_parse_with_a_false_default_and_an_alias_placeholder() {
    let (config, inv) =
        Inventory::from_toml("[hosts.remote]\n[hosts.local]\nlocal = true\n").unwrap();
    assert!(!config.hosts["remote"].local);
    assert!(config.hosts["local"].local);
    let host = inv.get("local").unwrap();
    assert!(host.local);
    assert_eq!(host.addr, "local");
}

#[test]
fn local_hosts_reject_an_explicit_address() {
    let error =
        Inventory::from_toml("[hosts.local]\nlocal = true\naddr = \"127.0.0.1\"\n").unwrap_err();
    assert!(matches!(
        error,
        InventoryError::LocalWithAddress { ref pattern } if pattern == "local"
    ));
    assert!(error.to_string().contains("explicit addr"));
}

#[test]
fn local_identity_is_a_wire_safe_typed_value() {
    let identity = LocalIdentity {
        uid: 1001,
        hostname: "edge".to_owned(),
    };
    let value = serde_json::to_value(&identity).unwrap();
    assert_eq!(value["uid"], 1001);
    assert_eq!(value["hostname"], "edge");
    assert_eq!(
        serde_json::from_value::<LocalIdentity>(value).unwrap(),
        identity
    );
}

#[test]
fn proxy_commands_default_to_none_and_must_be_absolute_paths() {
    let (config, _) = Inventory::from_toml("[hosts.a]\naddr = \"a\"\n").unwrap();
    assert!(config.ssh.proxy_commands.is_empty());

    let (config, _) =
        Inventory::from_toml("[ssh]\nproxy_commands = [\"/usr/local/bin/tsh\", \"/usr/bin/nc\"]\n")
            .unwrap();
    assert_eq!(
        config.ssh.proxy_commands,
        ["/usr/local/bin/tsh", "/usr/bin/nc"]
    );

    // A bare name would be found through PATH, and the grant is of one
    // program. Refused where `config check` will see it.
    for value in ["tsh", "./tsh", "bin/tsh", "~/bin/tsh", ""] {
        let text = format!("[ssh]\nproxy_commands = [\"/usr/bin/nc\", \"{value}\"]\n");
        match Inventory::from_toml(&text) {
            Err(InventoryError::ProxyCommandNotAbsolute { value: refused }) => {
                assert_eq!(refused, value);
            }
            other => panic!("{value:?} must be refused, got {other:?}"),
        }
    }
    let message = Inventory::from_toml("[ssh]\nproxy_commands = [\"tsh\"]\n")
        .unwrap_err()
        .to_string();
    assert!(
        message.contains("\"tsh\" is not an absolute path"),
        "{message}"
    );

    // The table rejects unknown keys like every other.
    assert!(matches!(
        Inventory::from_toml("[ssh]\nproxy_command = [\"/usr/bin/nc\"]\n"),
        Err(InventoryError::Parse { .. })
    ));
}

#[test]
fn an_address_that_reads_as_an_ssh_option_is_refused_at_load() {
    let text = r#"
[hosts.evil]
addr = "-oProxyCommand=touch /tmp/pwned"
"#;
    // Refused where `config check` will see it, not at fan-out time: this
    // is the value that would have become argv on the operator's own
    // machine.
    assert!(matches!(
        Inventory::from_toml(text),
        Err(InventoryError::OptionLikeAddress { field: "addr", .. })
    ));

    let peer = r#"
[hosts.evil]
addr = "10.254.0.2"
peer_addr = "--rsh=sh"
"#;
    assert!(matches!(
        Inventory::from_toml(peer),
        Err(InventoryError::OptionLikeAddress {
            field: "peer_addr",
            ..
        })
    ));

    // And an ordinary address still loads.
    assert!(Inventory::from_toml("[hosts.ok]\naddr = \"10.254.0.3\"\n").is_ok());
}

#[test]
fn an_address_pattern_of_the_wrong_arity_is_refused_rather_than_guessed() {
    let text = r#"
[hosts."queue[1-3]"]
addr = "queue[1-2].net"
"#;
    assert!(matches!(
        Inventory::from_toml(text),
        Err(InventoryError::PatternArityMismatch {
            field: "addr",
            hosts: 3,
            addrs: 2,
            ..
        })
    ));
}

#[test]
fn an_ipv6_literal_address_is_taken_verbatim_not_as_a_rangeset() {
    // `[2001:db8::1]` is an address, not a bracket group. Before
    // the fix this reached `expand_rangeset` and failed as InvalidRange.
    for (text, addr) in [
        ("[hosts.v6]\naddr = \"[2001:db8::1]\"\n", "[2001:db8::1]"),
        ("[hosts.v6]\naddr = \"2001:db8::1\"\n", "2001:db8::1"),
        ("[hosts.v6]\naddr = \"[fe80::1%eth0]\"\n", "[fe80::1%eth0]"),
        ("[hosts.v6]\naddr = \"fe80::1%eth0\"\n", "fe80::1%eth0"),
        ("[hosts.v6]\naddr = \"[::1]\"\n", "[::1]"),
    ] {
        let (_, inv) = Inventory::from_toml(text).unwrap_or_else(|e| panic!("{text}: {e}"));
        assert_eq!(inv.get("v6").unwrap().addr, addr, "{text}");
    }
    let peer = "[hosts.v6]\naddr = \"v6.example\"\npeer_addr = \"[fe80::1%eth0]\"\n";
    let (_, inv) = Inventory::from_toml(peer).unwrap();
    assert_eq!(
        inv.get("v6").unwrap().peer_addr.as_deref(),
        Some("[fe80::1%eth0]")
    );
}

#[test]
fn an_ipv6_literal_shared_by_a_host_pattern_is_still_an_arity_mismatch() {
    let text = "[hosts.\"queue[1-3]\"]\naddr = \"[2001:db8::1]\"\n";
    assert!(matches!(
        Inventory::from_toml(text),
        Err(InventoryError::PatternArityMismatch {
            field: "addr",
            hosts: 3,
            addrs: 1,
            ..
        })
    ));
}

#[test]
fn a_bracketed_value_that_is_not_an_ipv6_literal_is_refused_by_the_bracket_rule() {
    for text in [
        "[hosts.v6]\naddr = \"[2001:db8::zz]\"\n",
        "[hosts.v6]\naddr = \"[10.254.0.2]\"\n",
        "[hosts.v6]\naddr = \"[fe80::1%]\"\n",
        "[hosts.v6]\naddr = \"[fe80::1]:22\"\n",
        "[hosts.v6]\naddr = \"v6.example\"\npeer_addr = \"[fe80::1%eth0]x\"\n",
    ] {
        let error = Inventory::from_toml(text)
            .err()
            .unwrap_or_else(|| panic!("{text}"));
        assert!(
            matches!(error, InventoryError::NotAnIpv6Literal { .. }),
            "{text}: {error}"
        );
        let message = error.to_string();
        assert!(message.contains("IPv6"), "{message}");
        assert!(message.contains("bracket"), "{message}");
    }
}

#[test]
fn slots_default_to_the_gpu_count_where_gpus_exist() {
    let inv = sample();
    assert_eq!(inv.get("edge").unwrap().slots, 1);
}

#[test]
fn explicit_slots_equal_to_gpu_count_keep_their_provenance() {
    let text = "[hosts.edge]\ngpus = 2\nslots = 2\n";
    let inv = Inventory::from_toml(text).unwrap().1;
    let host = inv.get("edge").unwrap();
    assert_eq!(host.slots, 2);
    assert!(host.slots_explicit);
}

#[test]
fn derived_slots_are_not_marked_explicit() {
    let inv = sample();
    assert!(!inv.get("edge").unwrap().slots_explicit);
}

#[test]
fn a_gpu_less_host_is_first_class_with_plain_concurrency_slots() {
    let inv = sample();
    let nas = inv.get("nas").unwrap();
    assert_eq!(nas.gpus, 0);
    assert_eq!(nas.slots, 2);
    assert!(nas.slots_explicit);
    assert!(!inv.get("hpc1-cluster").unwrap().slots_explicit);
}

#[test]
fn a_no_exec_host_is_excluded_from_the_all_group() {
    let inv = sample();
    assert!(inv.get("hpc1-cluster").is_some());
    assert!(!inv.all_hosts().iter().any(|h| h == "hpc1-cluster"));
}

#[test]
fn naming_a_no_exec_host_directly_is_refused_rather_than_obeyed() {
    // Leaving it out of `@all` was, for a long time, the only thing the tag
    // did — so `run --on hpc1-cluster` and `run --on %hpc` both went ahead
    // while `config check` printed "refused by run/submit" underneath. The
    // tag is usually on a shared login node, where fanning a command out is
    // against the site's policy rather than merely a bad idea.
    let inv = sample();
    let tagged = inv.get("hpc1-cluster").cloned().unwrap();
    let plain = inv.get("edge").cloned().unwrap();

    assert!(super::no_exec_refusal(slice::from_ref(&plain)).is_none());
    let refusal = super::no_exec_refusal(&[plain, tagged]).expect("a tagged host must be refused");
    // The message names the host, because "some host in your set" sends the
    // reader back to the inventory to work out which.
    assert!(refusal.contains("hpc1-cluster"), "{refusal}");
    assert!(refusal.contains(NO_EXEC_TAG), "{refusal}");
}

#[test]
fn a_group_naming_an_undefined_host_fails_the_check() {
    let text = r#"
[hosts.edge]
[groups]
work = ["edge", "ghost"]
"#;
    assert!(matches!(
        Inventory::from_toml(text),
        Err(InventoryError::GroupNamesUnknownHost { host, .. }) if host == "ghost"
    ));
}

#[test]
fn a_group_named_all_is_refused_because_at_all_means_the_whole_fleet() {
    // `@all` resolves to every host before configured groups are
    // consulted, so a group spelled `all` could never narrow a set: it
    // would only make `@all` look narrower than it is.
    let text = r#"
[hosts.edge]
[hosts.queue1]
[groups]
all = ["queue1"]
"#;
    assert!(
        matches!(
            Inventory::from_toml(text),
            Err(InventoryError::ReservedGroupName { ref name }) if name == "all"
        ),
        "{:?}",
        Inventory::from_toml(text).map(|_| ())
    );
}

#[test]
fn two_patterns_expanding_onto_the_same_host_are_refused() {
    let text = r#"
[hosts."queue[1-2]"]
addr = "queue[1-2]"
[hosts.queue1]
addr = "queue1"
"#;
    assert!(matches!(
        Inventory::from_toml(text),
        Err(InventoryError::DuplicateHost { name, .. }) if name == "queue1"
    ));
}

#[test]
fn durations_parse_in_the_units_the_config_documents() {
    assert_eq!(duration_str::parse("0"), Some(Duration::ZERO));
    assert_eq!(duration_str::parse("15s"), Some(Duration::from_secs(15)));
    assert_eq!(
        duration_str::parse("250ms"),
        Some(Duration::from_millis(250))
    );
    assert_eq!(duration_str::parse("2m"), Some(Duration::from_secs(120)));
    assert_eq!(duration_str::parse("1h"), Some(Duration::from_secs(3600)));
    assert_eq!(duration_str::parse("nope"), None);
}

#[test]
fn token_authority_is_explicit_validated_and_independent_of_inventory_order() {
    let authority = "[token_authority]\nlocator = \"a\"\nmachine_id = \"machine-a\"\nnamespace = \"fleet-one\"\n";
    let (config, _) = Inventory::from_toml("[hosts.a]\n").unwrap();
    assert!(config.token_authority.is_none());
    for hosts in ["[hosts.a]\n[hosts.b]\n", "[hosts.b]\n[hosts.a]\n"] {
        let (config, inventory) = Inventory::from_toml(&format!("{authority}{hosts}")).unwrap();
        assert_eq!(
            config
                .token_authority
                .unwrap()
                .host(inventory.hosts())
                .unwrap()
                .name,
            "a"
        );
    }
    assert!(Inventory::from_toml(&format!("{authority}[hosts.b]\n")).is_err());
    assert!(
        Inventory::from_toml(&format!("{authority}[hosts.a]\ntags = [\"no-exec\"]\n")).is_err()
    );
    assert!(
        Inventory::from_toml(&format!(
            "{}[hosts.a]\n",
            authority.replace("fleet-one", "../other")
        ))
        .is_err()
    );
}

#[test]
fn duration_overflow_is_rejected_without_panicking() {
    for (unit, multiplier) in [("m", 60_u64), ("h", 3600_u64)] {
        let largest = u64::MAX / multiplier;
        assert_eq!(
            super::parse_duration(&format!("{largest}{unit}")),
            Some(Duration::from_secs(largest * multiplier))
        );
        assert_eq!(
            super::parse_duration(&format!("{}{unit}", largest + 1)),
            None
        );
        assert_eq!(super::parse_duration(&format!("{}{unit}", u64::MAX)), None);
    }
    assert_eq!(super::parse_duration("18446744073709551616s"), None);
    assert_eq!(super::parse_duration("-1s"), None);
    assert_eq!(super::parse_duration("1.5m"), None);
    assert_eq!(
        super::parse_duration("18446744073709551615s"),
        Some(Duration::from_secs(u64::MAX))
    );
}

#[test]
fn defaults_apply_when_the_config_omits_them() {
    let (config, _) = Inventory::from_toml("[hosts.edge]\n").unwrap();
    assert_eq!(config.defaults.max_concurrent, 16);
    assert_eq!(config.limits.max_hosts_per_op, 64);
    assert!(config.defaults.command_timeout.is_zero());
}

#[test]
fn an_unknown_configuration_key_is_reported_rather_than_ignored() {
    let text = "[hosts.edge]\naddrr = \"edge\"\n";
    assert!(matches!(
        Inventory::from_toml(text),
        Err(InventoryError::Parse { .. })
    ));
}

/// An unknown key is a typo or a key from a newer release, and the parser
/// cannot tell which. The message names the release that is reading, so
/// the person who just copied a key out of a newer document knows to
/// update the binary rather than delete the line.
#[test]
fn an_unknown_key_names_the_release_that_did_not_know_it() {
    let text = "[hosts.edge]\naddr = \"edge\"\n\n[from_the_future]\nkey = true\n";
    let message = Inventory::from_toml(text).unwrap_err().to_string();
    assert!(
        message.contains("unknown field `from_the_future`"),
        "{message}"
    );
    assert!(
        message.contains(&format!("spacedeck {}", env!("CARGO_PKG_VERSION"))),
        "{message}"
    );
    assert!(message.contains("newer release"), "{message}");

    // A parse error that is not about a key is left exactly as the parser
    // said it: a broken string gets no lecture about releases.
    let message = Inventory::from_toml("[hosts.edge]\naddr = \"edge\n")
        .unwrap_err()
        .to_string();
    assert!(!message.contains("newer release"), "{message}");
}

#[test]
fn the_inventory_resolves_host_set_expressions() {
    let inv = sample();
    let set = HostSet::resolve("@queues!queue2,edge", &inv, Allowlist::Enforced).unwrap();
    assert_eq!(set.hosts(), ["queue1", "queue3", "edge"]);
}

#[test]
fn a_tag_or_group_the_host_set_grammar_would_split_is_refused() {
    for (text, kind, name) in [
        ("[hosts.a]\ntags = [\"gpu,arm\"]\n", "tag", "gpu,arm"),
        ("[hosts.a]\ntags = [\"not!this\"]\n", "tag", "not!this"),
        ("[hosts.a]\ntags = [\"\"]\n", "tag", ""),
        ("[hosts.a]\ntags = [\" gpu\"]\n", "tag", " gpu"),
        ("[hosts.a]\n[groups]\n\"g[1\" = [\"a\"]\n", "group", "g[1"),
        ("[hosts.a]\n[groups]\n\"x,y\" = [\"a\"]\n", "group", "x,y"),
    ] {
        assert!(
            matches!(
                Inventory::from_toml(text),
                Err(InventoryError::UnselectableName { kind: k, name: ref n })
                    if k == kind && n == name
            ),
            "{text}: {:?}",
            Inventory::from_toml(text).map(|_| ())
        );
    }
    Inventory::from_toml(
            "[hosts.a]\ntags = [\"gpu-arm\", \"x86_64\", \"r[1,2]\"]\n[groups]\nqueues = [\"a\"]\n\"g[1]\" = [\"a\"]\n",
        )
        .unwrap();
    // Brackets that close stay one term, so these remain selectable.
    let (_, inventory) = Inventory::from_toml(
        "[hosts.a]\ntags = [\"r[1,2]\"]\n[hosts.b]\n[groups]\n\"g[1]\" = [\"a\"]\n",
    )
    .unwrap();
    for expression in ["%r[1,2]", "@g[1]", "%r[1,2],@g[1]"] {
        let set = HostSet::resolve(expression, &inventory, Allowlist::Enforced).unwrap();
        assert_eq!(set.hosts(), ["a"], "{expression}");
    }
}

#[test]
fn a_host_name_that_is_not_one_path_component_is_refused() {
    for (text, name) in [
        ("[hosts.\"..\"]\n", ".."),
        ("[hosts.\".\"]\n", "."),
        ("[hosts.\"a/b\"]\n", "a/b"),
        ("[hosts.\"n[1-2]/x\"]\n", "n1/x"),
    ] {
        assert!(
            matches!(
                Inventory::from_toml(text),
                Err(InventoryError::PathUnsafeHost { name: ref n, .. }) if n == name
            ),
            "{text}: {:?}",
            Inventory::from_toml(text).map(|_| ())
        );
    }
    Inventory::from_toml("[hosts.\"...\"]\n[hosts.\"a..b\"]\n").unwrap();
}

#[test]
fn a_host_name_the_host_set_grammar_would_not_select_is_refused() {
    for (text, name) in [
        ("[hosts.\"foo!bar\"]\n", "foo!bar"),
        ("[hosts.\"foo,bar\"]\n", "foo,bar"),
        ("[hosts.\"n[1-2]!x\"]\n", "n1!x"),
        ("[hosts.\"\"]\n", ""),
        ("[hosts.\" a\"]\n", " a"),
        ("[hosts.\"@a\"]\n", "@a"),
        ("[hosts.\"%a\"]\n", "%a"),
    ] {
        assert!(
            matches!(
                Inventory::from_toml(text),
                Err(InventoryError::UnselectableHost { name: ref n, .. }) if n == name
            ),
            "{text}: {:?}",
            Inventory::from_toml(text).map(|_| ())
        );
    }
    // Each expanded name is one term, so a bracketed pattern stays valid.
    let (_, inventory) = Inventory::from_toml("[hosts.\"n[1,2]\"]\n[hosts.\"a.b-c_d\"]\n").unwrap();
    for (expression, hosts) in [("n1,a.b-c_d", ["a.b-c_d", "n1"]), ("n[1-2]", ["n1", "n2"])] {
        let set = HostSet::resolve(expression, &inventory, Allowlist::Enforced).unwrap();
        let mut selected = set.hosts().to_vec();
        selected.sort();
        assert_eq!(selected, hosts, "{expression}");
    }
}

#[test]
fn tag_selection_reads_the_inventory_tags() {
    let inv = sample();
    let set = HostSet::resolve("%aarch64", &inv, Allowlist::Enforced).unwrap();
    assert_eq!(set.hosts(), ["queue1", "queue2", "queue3"]);
}

#[test]
fn a_mac_belongs_to_one_host_and_has_to_be_one() {
    let one = r#"
[hosts.relay01]
addr = "relay01"
mac = "02:aa:bb:12:34:56"
"#;
    let (_, inventory) = Inventory::from_toml(one).unwrap();
    assert_eq!(
        inventory.get("relay01").unwrap().mac.as_deref(),
        Some("02:aa:bb:12:34:56")
    );
    let many = r#"
[hosts."queue[1-2]"]
addr = "queue[1-2]"
mac = "02:aa:bb:12:34:56"
"#;
    assert!(matches!(
        Inventory::from_toml(many),
        Err(InventoryError::MacOnPattern { count: 2, .. })
    ));
    let bad = r#"
[hosts.relay01]
addr = "relay01"
mac = "not-a-mac"
"#;
    assert!(matches!(
        Inventory::from_toml(bad),
        Err(InventoryError::BadMac { .. })
    ));
}

#[test]
fn a_reservation_parses_and_refuses_what_it_cannot_honour() {
    let good = r#"
[hosts.queue1]
addr = "queue1"
reserve = { tz = "Europe/Paris", days = ["sat", "sun"] }
"#;
    let (_, inventory) = Inventory::from_toml(good).unwrap();
    let reserve = inventory.get("queue1").unwrap().reserve.clone().unwrap();
    assert_eq!(reserve.days, [Weekday::Sat, Weekday::Sun]);
    assert_eq!(reserve.describe(), "sat, sun (Europe/Paris)");

    for (days, tz, wanted) in [
        ("[]", "Europe/Paris", "names no weekday"),
        (r#"["sat", "sat"]"#, "Europe/Paris", "names sat twice"),
        (r#"["sat"]"#, "", "tz cannot be empty"),
        #[cfg(feature = "system")]
        (r#"["sat"]"#, "Mars/Olympus_Mons", "Mars/Olympus_Mons"),
    ] {
        let text = format!(
            "[hosts.queue1]\naddr = \"queue1\"\nreserve = {{ tz = \"{tz}\", days = {days} }}\n"
        );
        match Inventory::from_toml(&text) {
            Err(error @ InventoryError::BadReserve { .. }) => {
                assert!(error.to_string().contains(wanted), "{error}");
            }
            other => panic!("{days} {tz:?}: {other:?}"),
        }
    }
    // A misspelt day is the parser's refusal, not a silent no-day.
    let misspelt = r#"
[hosts.queue1]
addr = "queue1"
reserve = { tz = "UTC", days = ["saturday"] }
"#;
    assert!(Inventory::from_toml(misspelt).is_err());
}

#[test]
fn a_host_window_parses_on_every_host_of_a_pattern_and_refuses_what_it_cannot_honour() {
    let good = r#"
[hosts."lab[03-04]"]
addr = "lab[03-04]"
window = { tz = "Europe/Paris", open = "22:00", close = "06:00" }

[hosts.relay01]
addr = "relay01"
"#;
    let (_, inventory) = Inventory::from_toml(good).unwrap();
    for name in ["lab03", "lab04"] {
        let window = inventory.get(name).unwrap().window.clone().unwrap();
        assert_eq!(
            (
                window.tz.as_str(),
                window.open.as_str(),
                window.close.as_str()
            ),
            ("Europe/Paris", "22:00", "06:00"),
            "{name}"
        );
    }
    assert_eq!(inventory.get("relay01").unwrap().window, None);

    for (tz, open, close, wanted) in [
        ("", "22:00", "06:00", "needs a timezone"),
        ("UTC", "22:00", "22:00", "distinct HH:MM"),
        ("UTC", "10pm", "06:00", "distinct HH:MM"),
        ("UTC", "22:00", "24:00", "distinct HH:MM"),
        ("UTC", "2:00", "06:00", "distinct HH:MM"),
        #[cfg(feature = "system")]
        ("Mars/Olympus_Mons", "22:00", "06:00", "Mars/Olympus_Mons"),
    ] {
        let text = format!(
            "[hosts.lab03]\naddr = \"lab03\"\n\
             window = {{ tz = \"{tz}\", open = \"{open}\", close = \"{close}\" }}\n"
        );
        match Inventory::from_toml(&text) {
            Err(error @ InventoryError::BadWindow { .. }) => {
                let message = error.to_string();
                assert!(message.starts_with("[hosts.\"lab03\"] window"), "{message}");
                assert!(message.contains(wanted), "{message}");
            }
            other => panic!("{tz:?} {open} {close}: {other:?}"),
        }
    }
    // A missing or misspelt key is the parser's refusal, not an open host.
    for text in [
        "[hosts.lab03]\naddr = \"lab03\"\nwindow = { tz = \"UTC\", open = \"22:00\" }\n",
        "[hosts.lab03]\naddr = \"lab03\"\n\
         window = { tz = \"UTC\", open = \"22:00\", close = \"06:00\", days = [\"sat\"] }\n",
    ] {
        assert!(Inventory::from_toml(text).is_err(), "{text}");
    }
}

/// 2026-10-23 is a Friday; Paris is two hours ahead until the 25th,
/// so 22:30 UTC is already Saturday there and 21:30 UTC is not.
#[cfg(feature = "system")]
#[test]
fn a_reservation_opens_on_the_local_weekday_of_its_zone() {
    let reserve = Reservation {
        tz: "Europe/Paris".to_owned(),
        days: vec![Weekday::Sat, Weekday::Sun],
    };
    let at = |text: &str| reserve.is_open_at(text.parse().unwrap()).unwrap();
    assert!(!at("2026-10-23T21:30Z"));
    assert!(at("2026-10-23T22:30Z"));
    assert!(at("2026-10-25T22:59Z"));
    // Sunday 23:59 local after the switch to UTC+1, then Monday.
    assert!(!at("2026-10-25T23:00Z"));
    let utc = Reservation {
        tz: "UTC".to_owned(),
        days: vec![Weekday::Fri],
    };
    assert!(
        utc.is_open_at("2026-10-23T23:59Z".parse().unwrap())
            .unwrap()
    );
}

#[test]
fn an_identity_belongs_to_one_host_and_cannot_be_empty() {
    let one = r#"
[hosts.queue1]
addr = "queue1"
machine_id = "0123abcd"
hostname = "queue-a1b2"
"#;
    let (_, inventory) = Inventory::from_toml(one).unwrap();
    let identity = inventory.get("queue1").unwrap().identity.clone().unwrap();
    assert_eq!(identity.machine_id.as_deref(), Some("0123abcd"));
    assert_eq!(identity.hostname.as_deref(), Some("queue-a1b2"));
    let (_, plain) = Inventory::from_toml("[hosts.queue1]\naddr = \"queue1\"\n").unwrap();
    assert_eq!(plain.get("queue1").unwrap().identity, None);

    let many = r#"
[hosts."queue[1-2]"]
addr = "queue[1-2]"
hostname = "queue"
"#;
    assert!(matches!(
        Inventory::from_toml(many),
        Err(InventoryError::IdentityOnPattern {
            field: "hostname",
            count: 2,
            ..
        })
    ));
    let empty = r#"
[hosts.queue1]
addr = "queue1"
machine_id = "  "
"#;
    assert!(matches!(
        Inventory::from_toml(empty),
        Err(InventoryError::EmptyIdentity {
            field: "machine_id",
            ..
        })
    ));
}

#[test]
fn an_identity_compares_trimmed_with_machine_ids_ignoring_case() {
    let identity = ExpectedIdentity {
        machine_id: Some("ABCDEF01".to_owned()),
        hostname: Some("queue-a1b2".to_owned()),
    };
    assert_eq!(identity.mismatch(Some("abcdef01\n"), " queue-a1b2\n"), None);
    let wrong_id = identity.mismatch(Some("ffff"), "queue-a1b2").unwrap();
    assert_eq!(
        (
            wrong_id.field,
            wrong_id.expected.as_str(),
            wrong_id.probed.as_str()
        ),
        ("machine_id", "ABCDEF01", "ffff")
    );
    assert_eq!(
        wrong_id.to_string(),
        r#"machine_id expected "ABCDEF01", the host reports "ffff""#
    );
    // Hostnames are exact.
    let wrong_name = identity.mismatch(Some("abcdef01"), "Queue-A1B2").unwrap();
    assert_eq!(wrong_name.field, "hostname");
    // Nothing reported is a mismatch, never a pass.
    assert_eq!(identity.mismatch(None, "queue-a1b2").unwrap().probed, "");
    assert_eq!(
        identity.mismatch(Some("abcdef01"), "").unwrap().field,
        "hostname"
    );
    let name_only = ExpectedIdentity {
        machine_id: None,
        hostname: Some("queue-a1b2".to_owned()),
    };
    assert_eq!(name_only.mismatch(None, "queue-a1b2"), None);
}

#[test]
fn host_windows_accept_whole_weekdays_and_reject_duplicates_and_unknown_fields() {
    let good = r#"
[hosts.fieldnode]
addr = "fieldnode"
window = { tz = "Europe/Paris", open = "18:00", close = "10:00", all_day = ["sat", "sun"] }
"#;
    let (_, inventory) = Inventory::from_toml(good).unwrap();
    assert_eq!(
        inventory
            .get("fieldnode")
            .unwrap()
            .window
            .as_ref()
            .unwrap()
            .all_day,
        vec![Weekday::Sat, Weekday::Sun]
    );
    let duplicate = good.replace("\"sat\", \"sun\"", "\"sat\", \"sat\"");
    let error = Inventory::from_toml(&duplicate).unwrap_err();
    assert!(matches!(error, InventoryError::BadWindow { .. }));
    assert!(error.to_string().contains("all_day names sat twice"));
    let unknown = good.replace("all_day =", "all_days =");
    let error = Inventory::from_toml(&unknown).unwrap_err().to_string();
    assert!(error.contains("unknown field `all_days`"), "{error}");
}

#[test]
fn derived_slots_are_the_gpu_count_or_one_without_gpus() {
    let text = "[hosts.plain]\naddr = \"plain.example\"\n\n[hosts.quad]\ngpus = 4\n";
    let inv = Inventory::from_toml(text).unwrap().1;
    let plain = inv.get("plain").unwrap();
    assert_eq!((plain.gpus, plain.slots), (0, 1));
    let quad = inv.get("quad").unwrap();
    assert_eq!((quad.gpus, quad.slots), (4, 4));
    assert!(!quad.slots_explicit);
}
