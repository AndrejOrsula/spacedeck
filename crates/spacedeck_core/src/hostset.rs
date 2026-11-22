//! Host-set expressions: rangesets, groups, tags, unions and exclusions.
//!
//! A host set is what every fleet verb takes as `--on`. The syntax is the one
//! clush and pdsh users already know:
//!
//! | Form | Meaning |
//! |------|---------|
//! | `edge` | one host by name |
//! | `queue[1-10]` | a rangeset, expanded to `queue1` … `queue10` |
//! | `lab[01-05]` | the same, and `node[01-10]` keeps its zero padding |
//! | `@queues` | a group defined in the inventory |
//! | `@all` | every inventory host not tagged `no-exec` |
//! | `%gpu` | every host carrying the tag `gpu` |
//! | `a,b` | union, evaluated left to right |
//! | `a!b` | difference, evaluated left to right |
//!
//! Order is preserved rather than sorted, because placement depends on it:
//! rank 0 of a gang lands on the first host of the result, so `edge,@queues`
//! and `@queues,edge` are deliberately different answers.
//!
//! Tag syntax has exactly two forms and they are not interchangeable. `%tag`
//! selects hosts *here*, inside a host-set expression. `require = ["tag"]`
//! constrains placement inside a manifest. A manifest wanting an arch lane
//! writes the latter.

use std::collections::{BTreeSet, HashSet};

use crate::inventory;
use crate::inventory::{Host, Inventory, Limits};
use std::iter;
use std::vec::IntoIter;

/// The inventory facts a host-set expression needs to resolve.
///
/// This is a trait rather than a concrete type so the algebra stays independent
/// of how an inventory is stored or parsed, and so it can be tested against a
/// fake catalog with no configuration file in sight.
pub trait HostCatalog {
    /// Every host eligible for `@all` — that is, every inventory host not
    /// tagged `no-exec`.
    fn all_hosts(&self) -> Vec<String>;
    /// The members of a named group, or `None` when no such group exists.
    fn group(&self, name: &str) -> Option<Vec<String>>;
    /// Every group name, for the message a mistyped `@group` gets.
    ///
    /// Defaulted to empty so a catalog that cannot enumerate its groups is
    /// still a catalog; the error then degrades to naming the group alone,
    /// which is what it said before this existed.
    fn group_names(&self) -> Vec<String> {
        Vec::new()
    }
    /// Every host carrying `tag`, in inventory order.
    fn hosts_with_tag(&self, tag: &str) -> Vec<String>;
    /// Whether `host` is defined in the inventory.
    ///
    /// The inventory doubles as the allowlist, so this is what stops a typo
    /// from becoming an operation against an unintended machine.
    fn is_known(&self, host: &str) -> bool;
    /// Every host the inventory defines, for the suggestion a mistyped name
    /// gets. Includes hosts tagged `no-exec`: a typo of a login node is still
    /// a typo. Defaulted to `all_hosts` so a catalog that cannot say more is
    /// still a catalog.
    fn host_names(&self) -> Vec<String> {
        self.all_hosts()
    }
}

/// How strictly a resolved host set is checked against the inventory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Allowlist {
    /// Every resolved host must exist in the inventory.
    ///
    /// This is the default, and it is a security property rather than a
    /// convenience: the inventory is the allowlist.
    #[default]
    Enforced,
    /// Accept hosts that are not in the inventory.
    ///
    /// Reachable from the CLI as `--unsafe-any-host`, and deliberately absent
    /// from the MCP face, where an agent must not be able to widen its own
    /// blast radius.
    Bypassed,
}

/// What the command line appends to a [`HostSetError::UnknownHost`] refusal.
///
/// Kept beside the error rather than in its message: the override exists on
/// one face only, and the faces that have none must not advertise it.
/// A constant rather than a copy in the CLI, so the flag's name is spelled in
/// one place.
pub const UNKNOWN_HOST_OVERRIDE_HINT: &str = "pass --unsafe-any-host to override";

/// Errors produced while resolving a host-set expression.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HostSetError {
    /// The expression was empty or contained an empty term.
    ///
    /// Usually a stray comma. Nothing was executed.
    #[error("empty host-set expression")]
    Empty,
    /// A rangeset bracket was never closed.
    #[error("unclosed '[' in host-set pattern {pattern:?}")]
    UnclosedBracket {
        /// The pattern as written.
        pattern: String,
    },
    /// A range bound was not a number, or the range ran backwards.
    #[error("invalid range {range:?} in host-set pattern {pattern:?}")]
    InvalidRange {
        /// The offending `a-b` fragment.
        range: String,
        /// The pattern it appeared in.
        pattern: String,
    },
    /// The expression expands to more hosts than the cap allows.
    ///
    /// Almost always a typo such as `node[1-100000]`. Nothing was executed.
    #[error("host-set pattern {pattern:?} expands to more than {cap} hosts")]
    TooLarge {
        /// The pattern that blew the cap.
        pattern: String,
        /// The cap that was exceeded.
        cap: usize,
    },
    /// The pattern has more bracket groups than [`MAX_BRACKET_GROUPS`].
    ///
    /// Each group is one level of expansion, so a long run of groups would
    /// recurse as deep as the pattern is long. Nothing was executed.
    #[error("host-set pattern {pattern:?} has more than {max} bracket groups")]
    TooManyGroups {
        /// The pattern that has too many groups.
        pattern: String,
        /// The most groups a pattern may have.
        max: usize,
    },
    /// A group referenced by the expression is not defined in the inventory.
    ///
    /// The known names come with it, and the closest of them when one is
    /// close. A mistyped `@group` is the same mistake as a mistyped sync
    /// profile, and that one has always answered with the list — leaving the
    /// reader to go and find `config sets` themselves was the inconsistency.
    #[error("unknown group {name:?}{hint}{known}")]
    UnknownGroup {
        /// The group name, without its leading `@`.
        name: String,
        /// ` (did you mean @work?)`, or empty when nothing is close enough.
        hint: String,
        /// `; known groups: @a, @b`, or empty when none can be listed.
        known: String,
    },
    /// A host resolved by the expression is not in the inventory allowlist.
    ///
    /// Two different mistakes end here: a typo, which the hint answers, and a
    /// host that is deliberately outside the inventory. Only the command line
    /// has an answer to the second — `--unsafe-any-host` — so the message
    /// does not name it: the MCP and HTTP faces have no override, and an agent
    /// told to pass a flag its face does not have retries in a loop or asks a
    /// person to relaunch with a flag that changes nothing. The
    /// command line appends [`UNKNOWN_HOST_OVERRIDE_HINT`] itself.
    #[error("host {host:?} is not in the inventory{hint}")]
    UnknownHost {
        /// The host that is not in the inventory.
        host: String,
        /// ` (did you mean "fieldnode"?)`, or empty when nothing is close enough.
        hint: String,
    },
    /// A host outside the inventory, named under `--unsafe-any-host`, that
    /// a job path cannot hold as one component, as the inventory
    /// refuses for its own entries.
    #[error(
        "host {host:?} cannot be used outside the inventory: a job path cannot hold it as one \
         component, because a host name cannot contain '/' or be '.' or '..'"
    )]
    PathUnsafeHost {
        /// The host as named.
        host: String,
    },
    /// A host outside the inventory, named under `--unsafe-any-host`, that
    /// begins with a dash. Its name becomes its address, and an address
    /// reaches `ssh` and `rsync` argv, where a leading dash is an option, so
    /// the inventory refuses such an address for its own entries.
    #[error(
        "host {host:?} cannot be used outside the inventory: it begins with '-', which ssh and \
         rsync would read as an option"
    )]
    OptionLikeHost {
        /// The host as named.
        host: String,
    },
    /// The expression parsed but named nothing.
    ///
    /// A group with no members, a tag nothing carries, or a difference that
    /// removed everything it unioned. Nothing was executed.
    #[error("{expression} matched no hosts in the inventory")]
    MatchedNothing {
        /// The expression as written, trimmed.
        expression: String,
    },
    /// The expression resolved to more hosts than `limits.max_hosts_per_op`.
    ///
    /// The message is [`crate::exec::ExecError::TooManyHosts`]'s word for
    /// word, so the blast-radius refusal reads the same whichever layer
    /// produced it. It is written out rather than formatted from that variant
    /// because the errors page is generated from these literals; a test
    /// compares the two strings, so the copy cannot drift silently.
    #[error(
        "{count} hosts exceeds the configured limit of {cap}; lower the host set or raise \
         limits.max_hosts_per_op"
    )]
    TooManyHosts {
        /// How many hosts the expression named.
        count: usize,
        /// The configured cap.
        cap: usize,
    },
    /// A host in the set is tagged `no-exec` and the verb runs something.
    #[error("{refusal}")]
    NoExec {
        /// The refusal from [`crate::inventory::no_exec_refusal`], which names
        /// the tagged hosts and says how to proceed.
        refusal: String,
    },
}

/// The one candidate close enough to `name` to be what was meant, if any.
///
/// Case-insensitive, and a transposition counts as one edit rather than two —
/// `wrok` is one slip away from `work`, whichever way the fingers went. The
/// distance allowed grows with the name, one edit for anything up to seven
/// characters and one more per four after that, so a short name is only ever
/// one slip away from a suggestion and a long one is never matched to
/// something unrelated. Ties go to the first candidate in sorted order, so
/// the answer does not depend on the order the caller listed them in.
///
/// Exact matches are not asked about: a caller has already established that
/// `name` is unknown, so a candidate at distance zero is the same letters in
/// a different case, and that is exactly the kind of suggestion worth making.
#[must_use]
pub fn did_you_mean<'a>(
    name: &str,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Option<String> {
    let allowed = 1 + name.len().saturating_sub(4) / 4;
    let needle: Vec<char> = name.to_lowercase().chars().collect();
    let mut sorted: Vec<&str> = candidates.into_iter().collect();
    sorted.sort_unstable();
    sorted.dedup();
    let mut best: Option<(usize, &str)> = None;
    for candidate in sorted {
        let hay: Vec<char> = candidate.to_lowercase().chars().collect();
        let distance = edit_distance(&needle, &hay);
        if distance <= allowed && best.is_none_or(|(d, _)| distance < d) {
            best = Some((distance, candidate));
        }
    }
    best.map(|(_, candidate)| candidate.to_owned())
}

/// Optimal string alignment distance: insertions, deletions, substitutions and
/// adjacent transpositions, each costing one.
fn edit_distance(a: &[char], b: &[char]) -> usize {
    let mut rows: Vec<Vec<usize>> = (0..=a.len())
        .map(|i| {
            let mut row = vec![0; b.len() + 1];
            row[0] = i;
            row
        })
        .collect();
    for (j, cell) in rows[0].iter_mut().enumerate() {
        *cell = j;
    }
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut best = (rows[i - 1][j] + 1)
                .min(rows[i][j - 1] + 1)
                .min(rows[i - 1][j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                best = best.min(rows[i - 2][j - 2] + 1);
            }
            rows[i][j] = best;
        }
    }
    rows[a.len()][b.len()]
}

/// `; known groups: @a, @b` for an error message, or empty when there are none.
///
/// `@all` is included because it is a group as far as the reader is concerned,
/// even though it is answered without consulting the catalog.
fn known_groups<C: HostCatalog + ?Sized>(catalog: &C) -> String {
    let mut names = catalog.group_names();
    if names.is_empty() {
        return String::new();
    }
    names.sort_unstable();
    names.dedup();
    let listed: Vec<String> = iter::once("@all".to_owned())
        .chain(names.into_iter().map(|n| format!("@{n}")))
        .collect();
    format!("; known groups: {}", listed.join(", "))
}

/// The largest number of hosts a single rangeset may expand to.
///
/// This is a guard against a typo, not a fleet-size limit; blast radius is
/// capped separately by `limits.max_hosts_per_op`.
pub const EXPANSION_CAP: usize = 4096;

/// The most bracket groups one rangeset may have, such as the two in
/// `rack[1-2]node[1-4]`. Like [`EXPANSION_CAP`], a guard against a malformed
/// pattern rather than a naming limit.
pub const MAX_BRACKET_GROUPS: usize = 16;

/// Expands a rangeset pattern such as `queue[1-4,6]` into concrete names.
///
/// Zero padding is preserved: `node[08-10]` yields `node08`, `node09`,
/// `node10`. Several bracket groups compose, so `rack[1-2]node[1-2]` yields
/// four names. A pattern with no bracket is returned unchanged, which is what
/// makes a plain host name a degenerate rangeset rather than a special case.
///
/// # Errors
///
/// Returns [`HostSetError::UnclosedBracket`] for a missing `]`,
/// [`HostSetError::InvalidRange`] for a non-numeric or backwards bound, and
/// [`HostSetError::TooLarge`] when the expansion exceeds [`EXPANSION_CAP`],
/// and [`HostSetError::TooManyGroups`] for more than [`MAX_BRACKET_GROUPS`]
/// groups.
pub fn expand_rangeset(pattern: &str) -> Result<Vec<String>, HostSetError> {
    if pattern.matches('[').count() > MAX_BRACKET_GROUPS {
        return Err(HostSetError::TooManyGroups {
            pattern: pattern.to_owned(),
            max: MAX_BRACKET_GROUPS,
        });
    }
    let mut out = Vec::new();
    expand_into(pattern, pattern, &mut out)?;
    Ok(out)
}

fn expand_into(pattern: &str, original: &str, out: &mut Vec<String>) -> Result<(), HostSetError> {
    let Some(open) = pattern.find('[') else {
        // The cap is checked here, at the only place a name is actually
        // produced. Checking it in the loop above instead made it approximate:
        // a nested pattern could add a whole inner expansion between two
        // checks, so `rack[1-64]node[1-64]` sailed past a cap of 4096 by
        // landing on it exactly.
        if out.len() >= EXPANSION_CAP {
            return Err(HostSetError::TooLarge {
                pattern: original.to_owned(),
                cap: EXPANSION_CAP,
            });
        }
        out.push(pattern.to_owned());
        return Ok(());
    };
    let Some(close_rel) = pattern[open..].find(']') else {
        return Err(HostSetError::UnclosedBracket {
            pattern: original.to_owned(),
        });
    };
    let close = open + close_rel;
    let prefix = &pattern[..open];
    let body = &pattern[open + 1..close];
    let suffix = &pattern[close + 1..];

    for item in body.split(',') {
        let item = item.trim();
        if item.is_empty() {
            return Err(HostSetError::InvalidRange {
                range: item.to_owned(),
                pattern: original.to_owned(),
            });
        }
        for value in expand_range_item(item, original)? {
            expand_into(&format!("{prefix}{value}{suffix}"), original, out)?;
        }
    }
    Ok(())
}

/// Expands one comma-separated item of a bracket body: `7` or `1-4`.
fn expand_range_item(item: &str, original: &str) -> Result<Vec<String>, HostSetError> {
    let invalid = || HostSetError::InvalidRange {
        range: item.to_owned(),
        pattern: original.to_owned(),
    };
    let Some((lo_s, hi_s)) = item.split_once('-') else {
        if !item.chars().all(|c| c.is_ascii_digit()) {
            return Err(invalid());
        }
        return Ok(vec![item.to_owned()]);
    };
    if !lo_s.chars().all(|c| c.is_ascii_digit()) || !hi_s.chars().all(|c| c.is_ascii_digit()) {
        return Err(invalid());
    }
    let (Ok(lo), Ok(hi)) = (lo_s.parse::<u64>(), hi_s.parse::<u64>()) else {
        return Err(invalid());
    };
    if hi < lo {
        return Err(invalid());
    }
    if usize::try_from(hi - lo).unwrap_or(usize::MAX) >= EXPANSION_CAP {
        return Err(HostSetError::TooLarge {
            pattern: original.to_owned(),
            cap: EXPANSION_CAP,
        });
    }
    // Padding is taken from the written width of the low bound, which is how
    // `node[08-10]` keeps its two digits.
    let width = if lo_s.starts_with('0') { lo_s.len() } else { 0 };
    Ok((lo..=hi).map(|n| format!("{n:0width$}")).collect())
}

/// Refuses a host the inventory does not define, suggesting the nearest name.
fn check_known<C: HostCatalog + ?Sized>(host: &str, catalog: &C) -> Result<(), HostSetError> {
    if catalog.is_known(host) {
        return Ok(());
    }
    let names = catalog.host_names();
    let hint = did_you_mean(host, names.iter().map(String::as_str))
        .map(|name| format!(" (did you mean {name:?}?)"))
        .unwrap_or_default();
    Err(HostSetError::UnknownHost {
        host: host.to_owned(),
        hint,
    })
}

/// A resolved, ordered, de-duplicated set of host names.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HostSet {
    hosts: Vec<String>,
}

impl HostSet {
    /// Resolves a host-set expression against an inventory.
    ///
    /// Terms are combined strictly left to right: `,` unions and `!` subtracts.
    /// `@queues,edge!queue3` therefore means "the queues and edge, minus
    /// queue3", and the reading never depends on precedence rules a user would
    /// have to memorise.
    ///
    /// # Errors
    ///
    /// Returns [`HostSetError::UnknownGroup`] for an undefined `@group`,
    /// [`HostSetError::UnknownHost`] when a resolved or excluded host is
    /// outside the inventory and `allowlist` is [`Allowlist::Enforced`], plus
    /// any error from [`expand_rangeset`].
    pub fn resolve<C: HostCatalog + ?Sized>(
        expr: &str,
        catalog: &C,
        allowlist: Allowlist,
    ) -> Result<Self, HostSetError> {
        let expr = expr.trim();
        if expr.is_empty() {
            return Err(HostSetError::Empty);
        }

        let mut hosts: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        for (op, term) in split_terms(expr) {
            let term = term.trim();
            if term.is_empty() {
                return Err(HostSetError::Empty);
            }
            let resolved = resolve_term(term, catalog)?;
            match op {
                Op::Union => {
                    for host in resolved {
                        if seen.insert(host.clone()) {
                            hosts.push(host);
                        }
                    }
                }
                Op::Difference => {
                    // A mistyped exclusion removes nothing, which leaves a
                    // wider target set than the user asked for. Under the
                    // allowlist it is refused like a mistyped target.
                    if allowlist == Allowlist::Enforced {
                        for host in &resolved {
                            check_known(host, catalog)?;
                        }
                    }
                    let drop: HashSet<String> = resolved.into_iter().collect();
                    hosts.retain(|h| !drop.contains(h));
                    seen.retain(|h| !drop.contains(h));
                }
            }
        }

        if allowlist == Allowlist::Enforced {
            for host in &hosts {
                check_known(host, catalog)?;
            }
        }

        Ok(Self { hosts })
    }

    /// Builds a host set from already-resolved names, preserving order and
    /// dropping duplicates.
    pub fn from_hosts<S: Into<String>, I: IntoIterator<Item = S>>(hosts: I) -> Self {
        let mut seen = HashSet::new();
        Self {
            hosts: hosts
                .into_iter()
                .map(Into::into)
                .filter(|h| seen.insert(h.clone()))
                .collect(),
        }
    }

    /// The resolved host names, in expression order.
    #[must_use]
    pub fn hosts(&self) -> &[String] {
        &self.hosts
    }

    /// The number of resolved hosts.
    #[must_use]
    pub fn len(&self) -> usize {
        self.hosts.len()
    }

    /// Whether the set resolved to no hosts at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hosts.is_empty()
    }

    /// Consumes the set, yielding the host names.
    #[must_use]
    pub fn into_hosts(self) -> Vec<String> {
        self.hosts
    }
}

/// Whether the hosts an expression resolves to are about to be run on.
///
/// The `no-exec` tag means "do not run things here", not "hide this machine",
/// so it refuses an [`Usage::Exec`] resolution and is invisible to a
/// [`Usage::ReadOnly`] one. A tagged login node still appears in `status`,
/// still receives a sync, and still answers `config hosts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Usage {
    /// Something will be executed on every resolved host.
    #[default]
    Exec,
    /// The hosts are only being described, queried or synced to.
    ReadOnly,
}

/// The host a name outside the inventory stands for under
/// [`Allowlist::Bypassed`].
///
/// Reachable only from the CLI's `--unsafe-any-host`. The name is used as the
/// address because there is nowhere else to learn one from, and every other
/// field takes the value an inventory entry with nothing but a name would get.
/// A name the inventory would refuse as a path component, or as an address,
/// is refused here too.
fn fabricated(name: &str) -> Result<Host, HostSetError> {
    if !inventory::path_safe_host_name(name) {
        return Err(HostSetError::PathUnsafeHost {
            host: name.to_owned(),
        });
    }
    if name.starts_with('-') {
        return Err(HostSetError::OptionLikeHost {
            host: name.to_owned(),
        });
    }
    Ok(Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    })
}

/// Resolves an expression all the way to the hosts a verb will act on.
///
/// [`HostSet::resolve`] answers "which names", and every face then had to
/// remember the three rules that turn names into hosts: an expression that
/// matches nothing is a refusal rather than a no-op, the blast-radius cap is
/// the configuration's and no argument may raise it, and a host tagged
/// `no-exec` refuses a verb that runs something. Three copies of those rules
/// existed and they had already drifted — one of them dropped an unresolvable
/// name silently, and one applied no cap at all. This is the only place they
/// live now.
///
/// # Errors
///
/// Any error from [`HostSet::resolve`], plus [`HostSetError::MatchedNothing`],
/// [`HostSetError::TooManyHosts`] and, for [`Usage::Exec`],
/// [`HostSetError::NoExec`].
pub fn resolve_hosts(
    expression: &str,
    inventory: &Inventory,
    allowlist: Allowlist,
    limits: &Limits,
    usage: Usage,
) -> Result<Vec<Host>, HostSetError> {
    let set = HostSet::resolve(expression, inventory, allowlist)?;
    if set.is_empty() {
        return Err(HostSetError::MatchedNothing {
            expression: expression.trim().to_owned(),
        });
    }
    if set.len() > limits.max_hosts_per_op {
        return Err(HostSetError::TooManyHosts {
            count: set.len(),
            cap: limits.max_hosts_per_op,
        });
    }
    let mut hosts = Vec::with_capacity(set.len());
    for name in set.hosts() {
        hosts.push(resolved_host(name, inventory, allowlist)?);
    }
    if usage == Usage::Exec
        && let Some(refusal) = inventory::no_exec_refusal(&hosts)
    {
        return Err(HostSetError::NoExec { refusal });
    }
    Ok(hosts)
}

/// The inventory host for a resolved name, fabricated when the allowlist is
/// bypassed.
fn resolved_host(
    name: &str,
    inventory: &Inventory,
    allowlist: Allowlist,
) -> Result<Host, HostSetError> {
    match inventory.get(name) {
        Some(host) => Ok(host.clone()),
        // Under `Allowlist::Enforced` this is unreachable, because the
        // resolution above already refused every unknown name; under
        // `Bypassed` it is the whole point.
        None if allowlist == Allowlist::Bypassed => fabricated(name),
        None => Err(HostSetError::UnknownHost {
            host: name.to_owned(),
            hint: String::new(),
        }),
    }
}

impl IntoIterator for HostSet {
    type Item = String;
    type IntoIter = IntoIter<String>;

    fn into_iter(self) -> Self::IntoIter {
        self.hosts.into_iter()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Union,
    Difference,
}

/// The hosts an expression names exactly: union terms that are one bare
/// inventory name, with no `@group`, `@all`, `%tag` or range, less any such
/// name a later `!name` subtracts.
///
/// This is the explicit request a weekday reservation yields to, so it is
/// read from the expression's text alone: `queue1-ops` and `%gpu,queue1-ops`
/// name `queue1-ops`; `queue[1-2]-ops`, `@weekend` and `%gpu` do not, and
/// neither does `queue1-ops!queue1-ops,%gpu`, whose later `%gpu` brings the
/// host back only broadly. A subtraction by group, tag or range is not
/// resolved here; callers intersect with the resolved set, which already
/// lacks whatever it removed.
#[must_use]
pub fn named_exactly(expression: &str) -> BTreeSet<String> {
    let mut named = BTreeSet::new();
    for (op, term) in split_terms(expression.trim()) {
        let term = term.trim();
        if term.is_empty() || term.starts_with(['@', '%']) || term.contains('[') {
            continue;
        }
        match op {
            Op::Union => {
                named.insert(term.to_owned());
            }
            Op::Difference => {
                named.remove(term);
            }
        }
    }
    named
}

/// Whether `name`, written after `@` or `%`, reaches the resolver as exactly
/// one term: no `,` or `!` outside brackets, and no bracket left open to
/// swallow the terms after it.
#[must_use]
pub fn is_one_term(name: &str) -> bool {
    let mut depth = 0usize;
    for ch in name.chars() {
        match ch {
            '[' => depth += 1,
            ']' => depth = depth.saturating_sub(1),
            ',' | '!' if depth == 0 => return false,
            _ => {}
        }
    }
    depth == 0
}

/// Splits an expression into `(operator, term)` pairs, left to right.
///
/// The separators are only recognised outside brackets, so `queue[1,2]` stays
/// one term rather than becoming two.
fn split_terms(expr: &str) -> Vec<(Op, &str)> {
    let mut terms = Vec::new();
    let mut op = Op::Union;
    let mut start = 0;
    let mut depth = 0usize;
    for (idx, ch) in expr.char_indices() {
        match ch {
            '[' => depth += 1,
            ']' => depth = depth.saturating_sub(1),
            ',' | '!' if depth == 0 => {
                terms.push((op, &expr[start..idx]));
                op = if ch == ',' { Op::Union } else { Op::Difference };
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }
    terms.push((op, &expr[start..]));
    terms
}

fn resolve_term<C: HostCatalog + ?Sized>(
    term: &str,
    catalog: &C,
) -> Result<Vec<String>, HostSetError> {
    if let Some(group) = term.strip_prefix('@') {
        if group == "all" {
            return Ok(catalog.all_hosts());
        }
        return catalog
            .group(group)
            .ok_or_else(|| {
                let names = catalog.group_names();
                let hint = did_you_mean(group, names.iter().map(String::as_str))
                    .map(|name| format!(" (did you mean @{name}?)"))
                    .unwrap_or_default();
                HostSetError::UnknownGroup {
                    name: group.to_owned(),
                    hint,
                    known: known_groups(catalog),
                }
            })
            .and_then(|members| {
                // Group members are themselves patterns, so `queues =
                // ["queue[1-10]"]` works without the inventory pre-expanding.
                let mut out = Vec::new();
                for member in members {
                    out.extend(expand_rangeset(&member)?);
                }
                Ok(out)
            });
    }
    if let Some(tag) = term.strip_prefix('%') {
        return Ok(catalog.hosts_with_tag(tag));
    }
    expand_rangeset(term)
}

#[cfg(test)]
mod tests;
