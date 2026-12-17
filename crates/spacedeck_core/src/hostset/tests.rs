#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{
    Allowlist, HostCatalog, HostSet, HostSetError, MAX_BRACKET_GROUPS, Usage, did_you_mean,
};
use crate::contract::ErrorCode;
#[cfg(feature = "system")]
use crate::exec::ExecError;
use crate::inventory;
use crate::inventory::{Inventory, Limits};
use std::collections::HashSet;

/// A catalog standing in for a parsed inventory.
/// A deterministic generator, so a failure is reproducible from the seed
/// printed in the assertion rather than from a run nobody can repeat.
///
/// `SplitMix64`, the same finalising mix the token hashing uses. `rand` is
/// not a dependency of this crate and a property test is not a reason to
/// make it one.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        if bound == 0 {
            return 0;
        }
        usize::try_from(self.next() % bound as u64).unwrap_or(0)
    }

    /// One term of an expression, drawn from what the algebra accepts.
    fn term(&mut self) -> String {
        let choices = [
            "edge",
            "relay01",
            "nas",
            "queue1",
            "queue2",
            "queue3",
            "@queues",
            "@work",
            "%gpu",
            "queue[1-3]",
            "queue[1-2]",
            "queue[2-3]",
        ];
        choices[self.below(choices.len())].to_owned()
    }
}

/// Resolves, returning the hosts or `None` when the algebra refused.
///
/// A refusal is a legitimate answer here — an expression that lands on the
/// empty set is a usage error by design — and a property about membership
/// has nothing to say about one.
fn resolve_opt(expr: &str) -> Option<Vec<String>> {
    HostSet::resolve(expr, &FakeCatalog, Allowlist::Enforced)
        .ok()
        .map(HostSet::into_hosts)
}

/// How many random expressions each property is checked over.
const ROUNDS: usize = 400;

#[test]
fn union_is_a_set_union_whichever_order_it_is_written() {
    // `a,b` and `b,a` may list hosts in different orders — order is the
    // inventory's, and the algebra is documented as left to right — but
    // they must contain the same hosts.
    let mut rng = Rng(0x5eed_0001);
    for round in 0..ROUNDS {
        let (a, b) = (rng.term(), rng.term());
        let left = resolve_opt(&format!("{a},{b}"));
        let right = resolve_opt(&format!("{b},{a}"));
        let sorted = |v: Option<Vec<String>>| {
            v.map(|mut v| {
                v.sort();
                v
            })
        };
        assert_eq!(
            sorted(left),
            sorted(right),
            "round {round}: `{a},{b}` and `{b},{a}` disagree"
        );
    }
}

#[test]
fn a_union_never_repeats_a_host() {
    // The blast-radius cap counts what this returns, so a duplicate is a
    // host counted twice against `max_hosts_per_op` — and a command sent
    // twice to one machine.
    let mut rng = Rng(0x5eed_0002);
    for round in 0..ROUNDS {
        let expr = format!("{},{},{}", rng.term(), rng.term(), rng.term());
        let Some(hosts) = resolve_opt(&expr) else {
            continue;
        };
        let mut seen = HashSet::new();
        for host in &hosts {
            assert!(
                seen.insert(host.clone()),
                "round {round}: `{expr}` repeats {host}"
            );
        }
    }
}

#[test]
fn exclusion_removes_exactly_what_it_names_and_nothing_else() {
    // Two halves of one property: the result shares nothing with the
    // excluded term, and takes nothing that was not already there.
    let mut rng = Rng(0x5eed_0003);
    for round in 0..ROUNDS {
        let (a, b) = (rng.term(), rng.term());
        let Some(base) = resolve_opt(&a) else {
            continue;
        };
        let Some(removed) = resolve_opt(&b) else {
            continue;
        };
        let Some(result) = resolve_opt(&format!("{a}!{b}")) else {
            // Excluding everything leaves the empty set, which is refused.
            assert!(
                base.iter().all(|h| removed.contains(h)),
                "round {round}: `{a}!{b}` refused but would not have been empty"
            );
            continue;
        };
        for host in &result {
            assert!(
                !removed.contains(host),
                "round {round}: `{a}!{b}` kept {host}"
            );
            assert!(
                base.contains(host),
                "round {round}: `{a}!{b}` invented {host}"
            );
        }
        for host in &base {
            assert!(
                removed.contains(host) || result.contains(host),
                "round {round}: `{a}!{b}` dropped {host}, which {b} does not name"
            );
        }
    }
}

#[test]
fn a_term_unioned_with_itself_is_itself() {
    let mut rng = Rng(0x5eed_0004);
    for round in 0..ROUNDS {
        let a = rng.term();
        assert_eq!(
            resolve_opt(&format!("{a},{a}")),
            resolve_opt(&a),
            "round {round}: `{a},{a}` is not `{a}`"
        );
    }
}

#[test]
fn resolution_is_deterministic() {
    // Two runs of the same expression must give the same list in the same
    // order, or `--plan` shows one placement and the run does another.
    let mut rng = Rng(0x5eed_0005);
    for round in 0..ROUNDS {
        let expr = format!("{},{}!{}", rng.term(), rng.term(), rng.term());
        assert_eq!(
            resolve_opt(&expr),
            resolve_opt(&expr),
            "round {round}: `{expr}` is not stable"
        );
    }
}

#[test]
fn a_rangeset_expands_to_exactly_its_range() {
    // Ascending, distinct, and as many names as the range has numbers.
    let mut rng = Rng(0x5eed_0006);
    for round in 0..ROUNDS {
        let low = rng.below(40);
        let span = rng.below(12);
        let high = low + span;
        let pattern = format!("node[{low}-{high}]");
        let expanded = super::expand_rangeset(&pattern).unwrap();
        assert_eq!(
            expanded.len(),
            span + 1,
            "round {round}: `{pattern}` gave {expanded:?}"
        );
        let expected: Vec<String> = (low..=high).map(|n| format!("node{n}")).collect();
        assert_eq!(expanded, expected, "round {round}: `{pattern}`");
    }
}

#[test]
fn a_reversed_or_absurd_range_is_refused_rather_than_guessed() {
    let mut rng = Rng(0x5eed_0007);
    for _ in 0..ROUNDS {
        let low = rng.below(50) + 1;
        let high = rng.below(low);
        assert!(
            super::expand_rangeset(&format!("node[{low}-{high}]")).is_err(),
            "`node[{low}-{high}]` must be refused"
        );
    }
}

struct FakeCatalog;

impl HostCatalog for FakeCatalog {
    fn all_hosts(&self) -> Vec<String> {
        ["edge", "relay01", "queue1", "queue2", "queue3", "nas"]
            .into_iter()
            .map(str::to_owned)
            .collect()
    }
    fn group(&self, name: &str) -> Option<Vec<String>> {
        match name {
            "queues" => Some(vec!["queue[1-3]".to_owned()]),
            "work" => Some(vec!["edge".to_owned(), "relay01".to_owned()]),
            _ => None,
        }
    }
    fn group_names(&self) -> Vec<String> {
        vec!["queues".to_owned(), "work".to_owned()]
    }
    fn hosts_with_tag(&self, tag: &str) -> Vec<String> {
        match tag {
            "gpu" => vec!["edge".to_owned(), "queue1".to_owned()],
            _ => Vec::new(),
        }
    }
    fn is_known(&self, host: &str) -> bool {
        self.all_hosts().iter().any(|h| h == host) || host == "hidden"
    }
}

fn resolve(expr: &str) -> Vec<String> {
    HostSet::resolve(expr, &FakeCatalog, Allowlist::Enforced)
        .unwrap()
        .into_hosts()
}

#[test]
fn rangeset_expansion_preserves_each_written_form() {
    let cases: &[(&str, &[&str])] = &[
        ("edge", &["edge"]),
        ("queue[1-4]", &["queue1", "queue2", "queue3", "queue4"]),
        ("queue[1-2,5]", &["queue1", "queue2", "queue5"]),
        ("node[08-10]", &["node08", "node09", "node10"]),
        (
            "queue[1-2].tailnet.ts.net",
            &["queue1.tailnet.ts.net", "queue2.tailnet.ts.net"],
        ),
        (
            "rack[1-2]node[1-2]",
            &["rack1node1", "rack1node2", "rack2node1", "rack2node2"],
        ),
    ];
    for (pattern, expected) in cases {
        let expanded = super::expand_rangeset(pattern).unwrap();
        let expanded: Vec<&str> = expanded.iter().map(String::as_str).collect();
        assert_eq!(expanded.as_slice(), *expected, "{pattern}");
    }
}

#[test]
fn malformed_rangesets_keep_their_error_variants() {
    assert!(matches!(
        super::expand_rangeset("queue[1-4"),
        Err(HostSetError::UnclosedBracket { .. })
    ));
    for pattern in ["queue[4-1]", "queue[a-c]"] {
        let error = super::expand_rangeset(pattern).unwrap_err();
        assert!(
            matches!(error, HostSetError::InvalidRange { .. }),
            "{pattern}: {error:?}"
        );
    }
}

#[test]
fn a_composed_rangeset_is_capped_where_names_are_made_not_where_ranges_are() {
    // Exactly the cap is allowed: EXPANSION_CAP is the largest expansion,
    // not the first refused one.
    assert_eq!(
        super::expand_rangeset("rack[1-64]node[1-64]")
            .unwrap()
            .len(),
        4096
    );

    // Over the cap must fail. Every individual range here is tiny, so this
    // only holds if the count is checked where a name is produced. The
    // previous version checked it in the range loop instead, where a whole
    // inner expansion could slip in between two checks.
    assert!(matches!(
        super::expand_rangeset("rack[1-100]node[1-100]"),
        Err(HostSetError::TooLarge { .. })
    ));
    assert!(matches!(
        super::expand_rangeset("a[1-9]b[1-9]c[1-9]d[1-9]"),
        Err(HostSetError::TooLarge { .. })
    ));
}

/// Each bracket group is one level of expansion, so a pattern of many
/// one-value groups produced one name through a recursion as deep as the
/// pattern was long. It is refused by its group count instead.
#[test]
fn a_pattern_with_too_many_bracket_groups_is_refused() {
    let at_limit = format!("n{}", "[1]".repeat(MAX_BRACKET_GROUPS));
    assert_eq!(
        super::expand_rangeset(&at_limit).unwrap(),
        [format!("n{}", "1".repeat(MAX_BRACKET_GROUPS))]
    );
    let over = format!("n{}", "[1]".repeat(MAX_BRACKET_GROUPS + 1));
    assert!(
        matches!(
            super::expand_rangeset(&over),
            Err(HostSetError::TooManyGroups {
                max: MAX_BRACKET_GROUPS,
                ..
            })
        ),
        "{:?}",
        super::expand_rangeset(&over)
    );
    // Deep enough to exhaust a thread's stack through the old recursion.
    let deep = format!("n{}", "[1]".repeat(200_000));
    assert!(matches!(
        super::expand_rangeset(&deep),
        Err(HostSetError::TooManyGroups { .. })
    ));
}

#[test]
fn an_absurd_range_is_refused_instead_of_allocated() {
    assert!(matches!(
        super::expand_rangeset("node[1-99999]"),
        Err(HostSetError::TooLarge { .. })
    ));
}

#[test]
fn a_group_expands_through_its_member_patterns() {
    assert_eq!(resolve("@queues"), ["queue1", "queue2", "queue3"]);
}

#[test]
fn the_all_group_is_built_in() {
    assert_eq!(resolve("@all").len(), 6);
}

#[test]
fn a_tag_selects_hosts_carrying_it() {
    assert_eq!(resolve("%gpu"), ["edge", "queue1"]);
}

#[test]
fn a_union_preserves_the_order_it_was_written_in() {
    assert_eq!(
        resolve("edge,@queues"),
        ["edge", "queue1", "queue2", "queue3"]
    );
    assert_eq!(
        resolve("@queues,edge"),
        ["queue1", "queue2", "queue3", "edge"]
    );
}

#[test]
fn a_union_drops_duplicates_without_reordering() {
    assert_eq!(
        resolve("edge,@queues,edge"),
        ["edge", "queue1", "queue2", "queue3"]
    );
}

#[test]
fn an_exclusion_subtracts_from_what_came_before() {
    assert_eq!(resolve("@queues!queue2"), ["queue1", "queue3"]);
}

#[test]
fn a_mistyped_exclusion_is_refused_rather_than_ignored() {
    // `@queues!sprak2` used to resolve to all three queues: the typo
    // removed nothing, and the command reached the host it meant to spare.
    assert!(matches!(
        HostSet::resolve("@queues!sprak2", &FakeCatalog, Allowlist::Enforced),
        Err(HostSetError::UnknownHost { host, .. })
            if host == "sprak2"
    ));
    // Without the allowlist an ad-hoc name is allowed on either side.
    assert_eq!(
        HostSet::resolve("@queues!sprak2", &FakeCatalog, Allowlist::Bypassed)
            .unwrap()
            .into_hosts(),
        ["queue1", "queue2", "queue3"]
    );
}

#[test]
fn exclusion_and_union_are_evaluated_left_to_right() {
    // (queues - queue2) + edge
    assert_eq!(resolve("@queues!queue2,edge"), ["queue1", "queue3", "edge"]);
    // queues + (edge - edge) => the edge added after the exclusion stays
    assert_eq!(resolve("@queues,edge!edge"), ["queue1", "queue2", "queue3"]);
}

#[test]
fn a_separator_inside_brackets_does_not_split_the_expression() {
    assert_eq!(resolve("queue[1,3]"), ["queue1", "queue3"]);
}

#[test]
fn an_undefined_group_is_named_in_the_error() {
    assert!(matches!(
        HostSet::resolve("@nope", &FakeCatalog, Allowlist::Enforced),
        Err(HostSetError::UnknownGroup { name, .. }) if name == "nope"
    ));
}

// A mistyped group used to name only itself, while a mistyped sync profile
// listed the alternatives. Same mistake, two answers.
#[test]
fn a_mistyped_group_is_told_which_groups_exist() {
    let message = HostSet::resolve("@nope", &FakeCatalog, Allowlist::Enforced)
        .expect_err("@nope is not a group")
        .to_string();
    assert!(message.contains("@all"), "{message}");
    assert!(message.contains("@work"), "{message}");
}

// A catalog that cannot enumerate its groups keeps the older, shorter
// message rather than growing an empty list.
#[test]
fn a_catalog_with_no_group_names_says_only_the_name() {
    struct Anonymous;
    impl HostCatalog for Anonymous {
        fn all_hosts(&self) -> Vec<String> {
            Vec::new()
        }
        fn group(&self, _: &str) -> Option<Vec<String>> {
            None
        }
        fn hosts_with_tag(&self, _: &str) -> Vec<String> {
            Vec::new()
        }
        fn is_known(&self, _: &str) -> bool {
            true
        }
    }
    let message = HostSet::resolve("@nope", &Anonymous, Allowlist::Enforced)
        .expect_err("@nope is not a group")
        .to_string();
    assert_eq!(message, "unknown group \"nope\"");
}

#[test]
fn a_host_outside_the_inventory_is_refused_by_default() {
    assert!(matches!(
        HostSet::resolve("stranger", &FakeCatalog, Allowlist::Enforced),
        Err(HostSetError::UnknownHost { host, .. }) if host == "stranger"
    ));
}

#[test]
fn the_allowlist_can_be_bypassed_deliberately() {
    let set = HostSet::resolve("stranger", &FakeCatalog, Allowlist::Bypassed).unwrap();
    assert_eq!(set.hosts(), ["stranger"]);
}

#[test]
fn an_empty_expression_is_an_error_rather_than_an_empty_fleet() {
    assert_eq!(
        HostSet::resolve("  ", &FakeCatalog, Allowlist::Enforced),
        Err(HostSetError::Empty)
    );
    assert_eq!(
        HostSet::resolve("edge,,relay01", &FakeCatalog, Allowlist::Enforced),
        Err(HostSetError::Empty)
    );
}
#[test]
fn a_mistyped_host_is_told_the_host_it_is_one_slip_from() {
    let message = HostSet::resolve("qeuue1", &FakeCatalog, Allowlist::Enforced)
        .expect_err("qeuue1 is not a host")
        .to_string();
    assert_eq!(
        message,
        "host \"qeuue1\" is not in the inventory (did you mean \"queue1\"?)"
    );
}

#[test]
fn a_host_nothing_like_any_known_one_gets_no_suggestion() {
    let message = HostSet::resolve("stranger", &FakeCatalog, Allowlist::Enforced)
        .expect_err("stranger is not a host")
        .to_string();
    assert_eq!(message, "host \"stranger\" is not in the inventory");
}

#[test]
fn a_mistyped_group_is_told_the_group_and_still_the_list() {
    let message = HostSet::resolve("@wrok", &FakeCatalog, Allowlist::Enforced)
        .expect_err("@wrok is not a group")
        .to_string();
    assert_eq!(
        message,
        "unknown group \"wrok\" (did you mean @work?); known groups: @all, @queues, @work"
    );
}

#[test]
fn did_you_mean_allows_one_slip_on_a_short_name_and_more_on_a_long_one() {
    let names = ["edge", "fieldnode", "queue1", "queue10"];
    let ask = |name: &str| did_you_mean(name, names);
    assert_eq!(ask("edg").as_deref(), Some("edge"));
    assert_eq!(ask("Edge").as_deref(), Some("edge"));
    assert_eq!(ask("fieldnod").as_deref(), Some("fieldnode"));
    assert_eq!(ask("feildnoed").as_deref(), Some("fieldnode"));
    assert_eq!(
        ask("queue11").as_deref(),
        Some("queue1"),
        "ties go to sorted-first"
    );
    assert_eq!(
        ask("ed"),
        None,
        "two edits on a four-letter name is a different name"
    );
    assert_eq!(ask("nas"), None);
    assert_eq!(did_you_mean("edge", []), None);
}

/// A three-host inventory with one login node tagged `no-exec`, which is
/// the shape every rule below needs.
fn fleet() -> Inventory {
    Inventory::from_toml(
        r#"
[hosts.edge]
addr = "edge"

[hosts.relay01]
addr = "relay01"

[hosts.login]
addr = "login"
tags = ["no-exec"]

[groups]
work = ["edge", "relay01"]
"#,
    )
    .unwrap()
    .1
}

fn limits(cap: usize) -> Limits {
    Limits {
        max_hosts_per_op: cap,
        ..Limits::default()
    }
}

#[test]
fn the_resolver_answers_hosts_rather_than_names() {
    let hosts = super::resolve_hosts(
        "@work",
        &fleet(),
        Allowlist::Enforced,
        &limits(8),
        Usage::Exec,
    )
    .unwrap();
    let names: Vec<&str> = hosts.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(names, ["edge", "relay01"]);
    // The inventory's fields come with them; a name-only answer would have
    // left every caller to look each host up again.
    assert_eq!(hosts[0].addr, "edge");
}

/// An expression naming nothing is a refusal, not an empty fan-out. A run
/// over zero hosts that reports success is the answer nobody can act on.
#[test]
fn an_expression_that_matches_nothing_is_refused() {
    let error = super::resolve_hosts(
        "%gpu",
        &fleet(),
        Allowlist::Enforced,
        &limits(8),
        Usage::ReadOnly,
    )
    .unwrap_err();
    assert_eq!(
        error,
        HostSetError::MatchedNothing {
            expression: "%gpu".to_owned()
        }
    );
    assert!(error.to_string().contains("matched no hosts"), "{error}");
}

/// The cap is the configuration's, and the refusal reads the same as the
/// one the executor raises, because it is formatted from that variant.
#[test]
fn the_blast_radius_cap_is_the_configurations() {
    // `@all` is two hosts here, because the login node is tagged
    // `no-exec`; naming all three is what exceeds a cap of two.
    let error = super::resolve_hosts(
        "edge,relay01,login",
        &fleet(),
        Allowlist::Enforced,
        &limits(2),
        Usage::ReadOnly,
    )
    .unwrap_err();
    assert_eq!(error, HostSetError::TooManyHosts { count: 3, cap: 2 });
    #[cfg(feature = "system")]
    assert_eq!(
        error.to_string(),
        ExecError::TooManyHosts { count: 3, cap: 2 }.to_string()
    );
    // One under the cap is fine, so the comparison is not off by one.
    assert!(
        super::resolve_hosts(
            "@all",
            &fleet(),
            Allowlist::Enforced,
            &limits(2),
            Usage::ReadOnly
        )
        .is_ok()
    );
}

/// `@all` skips a `no-exec` host, but naming it does not, and that is the
/// case the rule exists for.
#[test]
fn a_no_exec_host_refuses_a_verb_that_runs_something() {
    let error = super::resolve_hosts(
        "edge,login",
        &fleet(),
        Allowlist::Enforced,
        &limits(8),
        Usage::Exec,
    )
    .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("login"), "{message}");
    assert!(message.contains(inventory::NO_EXEC_TAG), "{message}");

    // The same set is readable: the tag says where not to run things, not
    // which machines to hide.
    let hosts = super::resolve_hosts(
        "edge,login",
        &fleet(),
        Allowlist::Enforced,
        &limits(8),
        Usage::ReadOnly,
    )
    .unwrap();
    assert_eq!(hosts.len(), 2);
}

/// The override is the CLI's `--unsafe-any-host` and nothing else reaches
/// it. The host it fabricates is defined here so the faces cannot each
/// invent a different one.
#[test]
fn a_host_outside_the_inventory_needs_the_override_and_is_then_fabricated() {
    let error = super::resolve_hosts(
        "stranger",
        &fleet(),
        Allowlist::Enforced,
        &limits(8),
        Usage::Exec,
    )
    .unwrap_err();
    assert!(
        matches!(error, HostSetError::UnknownHost { ref host, .. } if host == "stranger"),
        "{error}"
    );

    let hosts = super::resolve_hosts(
        "stranger",
        &fleet(),
        Allowlist::Bypassed,
        &limits(8),
        Usage::Exec,
    )
    .unwrap();
    assert_eq!(hosts.len(), 1);
    assert_eq!(hosts[0].name, "stranger");
    assert_eq!(hosts[0].addr, "stranger");
    assert_eq!(hosts[0].slots, 1);
    assert_eq!(hosts[0].gpus, 0);
    assert!(hosts[0].tags.is_empty());

    // A name the inventory would refuse as a path component is refused
    // here too.
    for name in ["..", ".", "../x", "a/b"] {
        assert_eq!(
            super::resolve_hosts(name, &fleet(), Allowlist::Bypassed, &limits(8), Usage::Exec),
            Err(HostSetError::PathUnsafeHost {
                host: name.to_owned()
            }),
            "{name}"
        );
    }
    assert_eq!(
        ErrorCode::from(&HostSetError::PathUnsafeHost {
            host: "..".to_owned()
        }),
        ErrorCode::InvalidHostSet
    );

    // The name becomes the address, which reaches `rsync`'s remote shell
    // as an argument; a leading dash would make it an `ssh` option.
    for name in ["-oProxyCommand=true", "-v"] {
        assert_eq!(
            super::resolve_hosts(name, &fleet(), Allowlist::Bypassed, &limits(8), Usage::Exec),
            Err(HostSetError::OptionLikeHost {
                host: name.to_owned()
            }),
            "{name}"
        );
    }
    assert_eq!(
        ErrorCode::from(&HostSetError::OptionLikeHost {
            host: "-v".to_owned()
        }),
        ErrorCode::InvalidHostSet
    );
}

/// An empty expression is still the parser's error, so the caller that
/// forgot `--on` reads about the expression rather than about the fleet.
#[test]
fn an_empty_expression_is_refused_before_the_inventory_is_consulted() {
    assert_eq!(
        super::resolve_hosts("", &fleet(), Allowlist::Enforced, &limits(8), Usage::Exec),
        Err(HostSetError::Empty)
    );
}

#[test]
fn only_a_bare_union_term_names_a_host_exactly() {
    let named = |expression: &str| -> Vec<String> {
        super::named_exactly(expression).into_iter().collect()
    };
    assert_eq!(named("queue1-ops"), ["queue1-ops"]);
    assert_eq!(named("%gpu,queue1-ops"), ["queue1-ops"]);
    assert_eq!(named(" queue1-ops , %gpu "), ["queue1-ops"]);
    for broad in ["queue[1-2]-ops", "@weekend", "%gpu", "@all", "%gpu!queue2"] {
        assert!(named(broad).is_empty(), "{broad} names nothing exactly");
    }
    // A later subtraction cancels the naming; a broad term that brings
    // the host back is not a request for it by name.
    assert!(named("queue1-ops,%gpu!queue1-ops").is_empty());
    assert!(named("queue1-ops!queue1-ops,%gpu").is_empty());
    assert_eq!(named("queue1-ops!queue1-ops,queue1-ops"), ["queue1-ops"]);
}

#[test]
fn default_exec_hosts_skips_no_exec_allows_empty_and_enforces_host_cap() {
    let (_, mixed) = Inventory::from_toml(
        "[hosts.a]\naddr = \"a\"\n\
         [hosts.b]\naddr = \"b\"\n\
         [hosts.jump]\naddr = \"jump\"\ntags = [\"no-exec\"]\n",
    )
    .unwrap();
    let names: Vec<String> = super::default_exec_hosts(&mixed, &limits(4))
        .unwrap()
        .into_iter()
        .map(|h| h.name)
        .collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(
        super::default_exec_hosts(&mixed, &limits(1)),
        Err(HostSetError::TooManyHosts { count: 2, cap: 1 })
    );

    let (_, only_no_exec) =
        Inventory::from_toml("[hosts.jump]\naddr = \"jump\"\ntags = [\"no-exec\"]\n").unwrap();
    assert!(
        super::default_exec_hosts(&only_no_exec, &limits(4))
            .unwrap()
            .is_empty()
    );
}
