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

use crate::inventory::{Host, Inventory, Limits};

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
    let listed: Vec<String> = std::iter::once("@all".to_owned())
        .chain(names.into_iter().map(|n| format!("@{n}")))
        .collect();
    format!("; known groups: {}", listed.join(", "))
}

/// The largest number of hosts a single rangeset may expand to.
///
/// This is a guard against a typo, not a fleet-size limit; blast radius is
/// capped separately by `limits.max_hosts_per_op`.
pub const EXPANSION_CAP: usize = 4096;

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
/// [`HostSetError::TooLarge`] when the expansion exceeds [`EXPANSION_CAP`].
pub fn expand_rangeset(pattern: &str) -> Result<Vec<String>, HostSetError> {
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
    if !crate::inventory::path_safe_host_name(name) {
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
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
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
        match inventory.get(name) {
            Some(host) => hosts.push(host.clone()),
            // Under `Allowlist::Enforced` this is unreachable, because the
            // resolution above already refused every unknown name; under
            // `Bypassed` it is the whole point.
            None if allowlist == Allowlist::Bypassed => hosts.push(fabricated(name)?),
            None => {
                return Err(HostSetError::UnknownHost {
                    host: name.clone(),
                    hint: String::new(),
                });
            }
        }
    }
    if usage == Usage::Exec
        && let Some(refusal) = crate::inventory::no_exec_refusal(&hosts)
    {
        return Err(HostSetError::NoExec { refusal });
    }
    Ok(hosts)
}

impl IntoIterator for HostSet {
    type Item = String;
    type IntoIter = std::vec::IntoIter<String>;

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
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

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
            let mut seen = std::collections::HashSet::new();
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
            let expanded = expand_rangeset(&pattern).unwrap();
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
                expand_rangeset(&format!("node[{low}-{high}]")).is_err(),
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
    fn a_plain_name_is_a_degenerate_rangeset() {
        assert_eq!(expand_rangeset("edge").unwrap(), ["edge"]);
    }

    #[test]
    fn a_rangeset_expands_over_its_bounds() {
        assert_eq!(
            expand_rangeset("queue[1-4]").unwrap(),
            ["queue1", "queue2", "queue3", "queue4"]
        );
    }

    #[test]
    fn a_rangeset_accepts_a_mixed_list() {
        assert_eq!(
            expand_rangeset("queue[1-2,5]").unwrap(),
            ["queue1", "queue2", "queue5"]
        );
    }

    #[test]
    fn a_rangeset_keeps_the_zero_padding_it_was_written_with() {
        assert_eq!(
            expand_rangeset("node[08-10]").unwrap(),
            ["node08", "node09", "node10"]
        );
    }

    #[test]
    fn a_rangeset_expands_around_a_suffix() {
        assert_eq!(
            expand_rangeset("queue[1-2].tailnet.ts.net").unwrap(),
            ["queue1.tailnet.ts.net", "queue2.tailnet.ts.net"]
        );
    }

    #[test]
    fn several_bracket_groups_compose() {
        assert_eq!(
            expand_rangeset("rack[1-2]node[1-2]").unwrap(),
            ["rack1node1", "rack1node2", "rack2node1", "rack2node2"]
        );
    }

    #[test]
    fn an_unclosed_bracket_is_an_error_rather_than_a_literal() {
        assert!(matches!(
            expand_rangeset("queue[1-4"),
            Err(HostSetError::UnclosedBracket { .. })
        ));
    }

    #[test]
    fn a_backwards_range_is_an_error() {
        assert!(matches!(
            expand_rangeset("queue[4-1]"),
            Err(HostSetError::InvalidRange { .. })
        ));
    }

    #[test]
    fn a_non_numeric_range_is_an_error() {
        assert!(matches!(
            expand_rangeset("queue[a-c]"),
            Err(HostSetError::InvalidRange { .. })
        ));
    }

    #[test]
    fn a_composed_rangeset_is_capped_where_names_are_made_not_where_ranges_are() {
        // Exactly the cap is allowed: EXPANSION_CAP is the largest expansion,
        // not the first refused one.
        assert_eq!(expand_rangeset("rack[1-64]node[1-64]").unwrap().len(), 4096);

        // Over the cap must fail. Every individual range here is tiny, so this
        // only holds if the count is checked where a name is produced. The
        // previous version checked it in the range loop instead, where a whole
        // inner expansion could slip in between two checks.
        assert!(matches!(
            expand_rangeset("rack[1-100]node[1-100]"),
            Err(HostSetError::TooLarge { .. })
        ));
        assert!(matches!(
            expand_rangeset("a[1-9]b[1-9]c[1-9]d[1-9]"),
            Err(HostSetError::TooLarge { .. })
        ));
    }

    #[test]
    fn an_absurd_range_is_refused_instead_of_allocated() {
        assert!(matches!(
            expand_rangeset("node[1-99999]"),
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
        let hosts = resolve_hosts(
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
        let error = resolve_hosts(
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
        let error = resolve_hosts(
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
            crate::exec::ExecError::TooManyHosts { count: 3, cap: 2 }.to_string()
        );
        // One under the cap is fine, so the comparison is not off by one.
        assert!(
            resolve_hosts(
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
        let error = resolve_hosts(
            "edge,login",
            &fleet(),
            Allowlist::Enforced,
            &limits(8),
            Usage::Exec,
        )
        .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("login"), "{message}");
        assert!(message.contains(crate::inventory::NO_EXEC_TAG), "{message}");

        // The same set is readable: the tag says where not to run things, not
        // which machines to hide.
        let hosts = resolve_hosts(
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
        let error = resolve_hosts(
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

        let hosts = resolve_hosts(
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
                resolve_hosts(name, &fleet(), Allowlist::Bypassed, &limits(8), Usage::Exec),
                Err(HostSetError::PathUnsafeHost {
                    host: name.to_owned()
                }),
                "{name}"
            );
        }
        assert_eq!(
            crate::contract::ErrorCode::from(&HostSetError::PathUnsafeHost {
                host: "..".to_owned()
            }),
            crate::contract::ErrorCode::InvalidHostSet
        );

        // The name becomes the address, which reaches `rsync`'s remote shell
        // as an argument; a leading dash would make it an `ssh` option.
        for name in ["-oProxyCommand=true", "-v"] {
            assert_eq!(
                resolve_hosts(name, &fleet(), Allowlist::Bypassed, &limits(8), Usage::Exec),
                Err(HostSetError::OptionLikeHost {
                    host: name.to_owned()
                }),
                "{name}"
            );
        }
        assert_eq!(
            crate::contract::ErrorCode::from(&HostSetError::OptionLikeHost {
                host: "-v".to_owned()
            }),
            crate::contract::ErrorCode::InvalidHostSet
        );
    }

    /// An empty expression is still the parser's error, so the caller that
    /// forgot `--on` reads about the expression rather than about the fleet.
    #[test]
    fn an_empty_expression_is_refused_before_the_inventory_is_consulted() {
        assert_eq!(
            resolve_hosts("", &fleet(), Allowlist::Enforced, &limits(8), Usage::Exec),
            Err(HostSetError::Empty)
        );
    }

    #[test]
    fn only_a_bare_union_term_names_a_host_exactly() {
        let named =
            |expression: &str| -> Vec<String> { named_exactly(expression).into_iter().collect() };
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
}
