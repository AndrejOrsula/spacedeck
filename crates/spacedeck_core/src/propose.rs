//! Proposing an inventory from an SSH configuration.
//!
//! In the core rather than in the CLI because two faces need the identical
//! answer: `config init --write` and the cockpit's host proposer. A cockpit
//! that produced a *nearly* identical block would be a second, quieter opinion
//! about what belongs in an allowlist, and the whole point of the proposal is
//! that accepting one is a deliberate act with one meaning.
//!
//! Imports are **proposals, not grants**, and nothing here writes a file.

use std::fmt::Write as _;

use crate::ssh::{SshConfigEntry, SshConfigFile};

/// The outcome of proposing an inventory from an SSH configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proposal {
    /// The rendered `config.toml` fragment.
    pub rendered: String,
    /// How many hosts were proposed as live entries.
    pub accepted: usize,
    /// How many were emitted commented out, with a reason.
    pub skipped: usize,
}

/// Builds an inventory proposal from SSH configuration text.
///
/// Imports are **proposals, not grants**. The inventory doubles as the
/// allowlist, so an uncurated import would put every forge and jump host inside
/// `@all` — and `run --on @all -- apt list --upgradable` would then reach
/// github.com. Anything that cannot be vouched for is emitted commented out
/// with the reason attached, so accepting it is a deliberate edit.
#[must_use]
pub fn propose_inventory(ssh_config: &str) -> Proposal {
    let parsed = SshConfigFile::parse(ssh_config);
    let mut out = String::new();
    let mut accepted = 0;
    let mut skipped = 0;

    out.push_str(
        "# Proposed by `spacedeck config init` from ~/.ssh/config.\n\
         #\n\
         # This file is also the allowlist: spacedeck refuses to operate on a host\n\
         # that is not described here. Entries that could not be vouched for are\n\
         # commented out with the reason. Read them before uncommenting.\n\n",
    );

    for entry in &parsed.entries {
        for pattern in &entry.patterns {
            render_host(&mut out, pattern, entry, &mut accepted, &mut skipped);
        }
    }

    Proposal {
        rendered: out,
        accepted,
        skipped,
    }
}

/// One host's proposed block, appended to `out`.
///
/// The single copy of what an entry looks like, so a preview and a write cannot
/// disagree about it.
fn render_host(
    out: &mut String,
    pattern: &str,
    entry: &SshConfigEntry,
    accepted: &mut usize,
    skipped: &mut usize,
) {
    if let Some(reason) = suspicious(pattern, entry) {
        *skipped += 1;
        let _ = write!(out, "# {reason}\n# [hosts.{pattern:?}]\n");
        if let Some(h) = &entry.hostname {
            let _ = writeln!(out, "# addr = {h:?}");
        }
        out.push('\n');
        return;
    }
    *accepted += 1;
    let _ = writeln!(out, "[hosts.{pattern:?}]");
    // The alias, never the resolved `HostName`. Connecting to the HostName
    // matches no `Host` block, so that block's `User`, `Port`, `ProxyJump` and
    // `IdentityFile` are all silently dropped — an import that looks right and
    // then logs in as the wrong user. This is also what 04 means by ssh_config
    // staying authoritative for *how* to connect while the inventory says
    // *what* a host is.
    let _ = writeln!(out, "addr = {pattern:?}");
    if let Some(hostname) = &entry.hostname {
        if hostname != pattern {
            let _ = writeln!(out, "# ~/.ssh/config resolves this to {hostname}");
        }
    }
    match shared_login_node(pattern, entry) {
        Some(reason) => {
            let _ = writeln!(out, "# {reason}");
            out.push_str("tags = [\"no-exec\"]\n\n");
        }
        None => out.push_str("tags = []\n\n"),
    }
}

/// Host names that look like code forges rather than machines.
const FORGES: [&str; 5] = ["github", "gitlab", "bitbucket", "codeberg", "sr.ht"];

/// Naming conventions that mean "shared login node" almost everywhere.
///
/// `access-` and `login.` are what HPC sites put in front of their front-end
/// hosts, and `-cluster` is what people call the alias for one.
const LOGIN_NODE_HINTS: [&str; 3] = ["access-", "login.", "-cluster"];

/// Whether an entry looks like a shared front-end rather than a machine of
/// yours.
///
/// Tagged rather than skipped, which is the whole point of the distinction: a
/// login node is still a sync destination and still worth a `status`, and the design
/// says so. What it must not be is inside `@all`, because
/// `run --on @all -- <anything>` then fans a command across an institution's
/// front-end — the same accident the forge check exists for, with a bigger
/// audience.
///
/// Being wrong here is cheap in the direction it can be wrong: the operator
/// deletes a tag. Being wrong the other way is a command on a machine belonging
/// to somebody else, which is why this proposes a tag and never a skip.
fn shared_login_node(pattern: &str, entry: &SshConfigEntry) -> Option<String> {
    let host = entry.hostname.as_deref().unwrap_or(pattern);
    let hint = LOGIN_NODE_HINTS
        .iter()
        .find(|h| host.contains(**h) || pattern.contains(**h))?;
    Some(format!(
        "{hint:?} says this is probably a shared login node, so it is proposed no-exec: \
         visible to sync and status, refused by run and submit, outside @all. \
         Delete the tag if it is really yours to run commands on."
    ))
}

/// Why a host entry should not be imported unreviewed.
fn suspicious(pattern: &str, entry: &SshConfigEntry) -> Option<String> {
    if pattern.contains('*') || pattern.contains('?') {
        return Some(format!(
            "skipped: {pattern:?} is a wildcard, and a wildcard in the allowlist is not an allowlist"
        ));
    }
    let host = entry.hostname.as_deref().unwrap_or(pattern);
    if FORGES.iter().any(|f| host.contains(f)) {
        return Some(format!(
            "skipped: {host:?} looks like a code forge rather than a machine you run commands on"
        ));
    }
    None
}

/// The block one alias would produce, for a cockpit preview.
///
/// Exactly what [`propose_inventory`] emits for that alias and nothing else, so
/// "the add-host diff equals what `config init --write` would have produced"
/// is true by construction rather than by two implementations agreeing.
///
/// `None` when the alias is not in the configuration at all.
#[must_use]
pub fn propose_host(ssh_config: &str, alias: &str) -> Option<Proposal> {
    let parsed = SshConfigFile::parse(ssh_config);
    let entry = parsed
        .entries
        .iter()
        .find(|entry| entry.patterns.iter().any(|p| p == alias))?;
    let mut out = String::new();
    let mut accepted = 0;
    let mut skipped = 0;
    render_host(&mut out, alias, entry, &mut accepted, &mut skipped);
    Some(Proposal {
        rendered: out,
        accepted,
        skipped,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    const CONFIG: &str = "\
Host edge
    HostName 10.254.0.4
    User alice

Host *.internal
    User alice

Host gh
    HostName github.com

Host access-cluster
    HostName access-cluster.example.edu

Host queue1
    HostName queue1
";

    /// A wildcard in an allowlist is not an allowlist: it is proposed commented
    /// out, with the reason attached.
    #[test]
    fn a_wildcard_is_never_a_live_entry() {
        let proposal = propose_inventory(CONFIG);
        assert!(
            proposal
                .rendered
                .contains("# skipped: \"*.internal\" is a wildcard"),
            "{}",
            proposal.rendered
        );
        assert!(
            !proposal.rendered.contains("[hosts.\"*.internal\"]\naddr"),
            "the wildcard must not be live"
        );
    }

    /// The inventory doubles as the allowlist, so an uncurated import would put
    /// a forge inside `@all` — and `run --on @all` would then reach github.com.
    /// Matched on the resolved `HostName`, because the alias is usually short.
    #[test]
    fn a_forge_is_recognised_by_where_it_points() {
        let proposal = propose_inventory(CONFIG);
        assert!(
            proposal
                .rendered
                .contains("looks like a code forge rather than a machine"),
            "{}",
            proposal.rendered
        );
        assert_eq!(proposal.skipped, 2, "the wildcard and the forge");
    }

    /// A login node is *tagged*, not skipped: it is still a sync destination
    /// and still worth a `status`. What it must not be is inside `@all`.
    #[test]
    fn a_shared_login_node_is_tagged_rather_than_skipped() {
        let proposal = propose_inventory(CONFIG);
        let block = proposal
            .rendered
            .split("[hosts.\"access-cluster\"]")
            .nth(1)
            .expect("the login node is a live entry");
        assert!(block.contains("tags = [\"no-exec\"]"), "{block}");
        assert!(block.contains("shared login node"), "{block}");
    }

    /// The alias, never the resolved `HostName`: connecting to the
    /// `HostName` matches no `Host` block, so that block's `User`, `Port`,
    /// `ProxyJump` and `IdentityFile` are silently dropped — an import that
    /// looks right and then logs in as the wrong user.
    #[test]
    fn the_address_is_the_alias_and_the_resolution_is_only_a_comment() {
        let proposal = propose_inventory(CONFIG);
        let block = proposal
            .rendered
            .split("[hosts.\"edge\"]")
            .nth(1)
            .expect("edge is a live entry");
        assert!(block.contains("addr = \"edge\""), "{block}");
        assert!(
            block.contains("# ~/.ssh/config resolves this to 10.254.0.4"),
            "{block}"
        );
        assert_eq!(proposal.accepted, 3, "edge, the login node, queue1");
    }

    /// The cockpit's preview and `config init --write` are the same renderer,
    /// so "the add-host diff equals what the CLI would have produced" is true
    /// by construction rather than by two implementations agreeing.
    #[test]
    fn one_alias_renders_exactly_as_the_whole_file_renders_it() {
        let whole = propose_inventory(CONFIG).rendered;
        let one = propose_host(CONFIG, "edge").expect("edge is in the configuration");
        assert!(whole.contains(&one.rendered), "{}", one.rendered);
        assert_eq!(one.accepted, 1);
        assert_eq!(one.skipped, 0);
        assert!(propose_host(CONFIG, "not-in-the-file").is_none());
    }
}
