//! Proposing an inventory from an SSH configuration.
//!
//! In the core rather than in the CLI because two faces need the identical
//! answer: `config init --write` and the cockpit's host proposer. A cockpit
//! that produced a *nearly* identical block would be a second, quieter opinion
//! about what belongs in an allowlist, and the whole point of the proposal is
//! that accepting one is a deliberate act with one meaning.
//!
//! Imports are **proposals, not grants**, and nothing here writes a file.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use crate::ssh::{JumpSpec, SshConfigDiagnostic, SshConfigEntry, SshConfigFile};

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
///
/// Text has no file to be relative to, so an `Include` here is read relative to
/// the working directory. A caller reading a file should load it with
/// [`SshConfigFile::load_result`] and call [`propose_from_config`], so includes
/// resolve as `ssh` resolves them.
#[must_use]
pub fn propose_inventory(ssh_config: &str) -> Proposal {
    propose_from_config(&SshConfigFile::parse(ssh_config))
}

/// Builds an inventory proposal from an already loaded SSH configuration.
///
/// The seam `config init` uses, with the configuration loaded exactly as the
/// transport loads it — `Include` expanded relative to the including file. The
/// import used to read the root file's text alone, so a `Host` defined under
/// `Include config.d/*` was silently left out, while `ping` to the same alias
/// followed the include and worked: the one import meant to be the allowlist
/// was quietly incomplete.
///
/// An include that could not be read is said at the top of the proposal as a
/// comment, because the hosts it would have added are missing from what
/// follows and the reader should know why.
#[must_use]
pub fn propose_from_config(parsed: &SshConfigFile) -> Proposal {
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

    out.push_str(
        "# Local execution is opt-in. Add a separate block, omit addr, and review its\n# account-level filesystem and process authority before uncommenting:\n# [hosts.\"local\"]\n# local = true\n\n",
    );

    for diagnostic in &parsed.diagnostics {
        if let SshConfigDiagnostic::Include(error) = diagnostic {
            let _ = writeln!(
                out,
                "# skipped: {error}; hosts defined in that include are not proposed, and \
                 spacedeck will not connect to any host while this include is unreadable\n"
            );
        }
    }

    let jumps = jump_hosts(parsed);
    // One table per alias. OpenSSH takes each setting from the first block
    // that names it, and `propose_host_from` renders that first block too; a
    // repeated `Host build` used to emit a second `[hosts."build"]`, which
    // TOML refuses, so `config init --write` produced an inventory its own
    // parser rejected. Skipped entries are deduplicated the same way.
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for entry in &parsed.entries {
        for pattern in &entry.patterns {
            if !seen.insert(pattern.as_str()) {
                continue;
            }
            render_host(
                &mut out,
                pattern,
                entry,
                &jumps,
                &mut accepted,
                &mut skipped,
            );
        }
    }

    // The default cap is what the first contact the README suggests,
    // `ping @all --accept-new`, meets first. An import larger than the cap
    // produced an inventory that refused its own `@all` with no `[limits]`
    // block in the file to edit, so the proposal carries one, commented out,
    // with the size that would admit this fleet.
    let cap = crate::inventory::Limits::default().max_hosts_per_op;
    if accepted > cap {
        let _ = write!(
            out,
            "# {accepted} hosts are proposed, and an operation on more than {cap} at once is\n\
             # refused by default — including `ping @all`. Name a smaller set, or raise the\n\
             # cap deliberately; it is the blast radius of every command.\n\
             # [limits]\n\
             # max_hosts_per_op = {accepted}\n\n"
        );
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
    jumps: &BTreeSet<String>,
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
    if let Some(hostname) = &entry.hostname
        && hostname != pattern
    {
        let _ = writeln!(out, "# ~/.ssh/config resolves this to {hostname}");
    }
    match shared_login_node(pattern, entry).or_else(|| jump_host(pattern, jumps)) {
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
    let host = host.to_ascii_lowercase();
    let pattern = pattern.to_ascii_lowercase();
    let hint = LOGIN_NODE_HINTS
        .iter()
        .find(|h| host.contains(**h) || pattern.contains(**h))?;
    Some(format!(
        "{hint:?} says this is probably a shared login node, so it is proposed no-exec: \
         visible to sync and status, refused by run and submit, outside @all. \
         Delete the tag if it is really yours to run commands on."
    ))
}

/// Every host named as a hop in some entry's `ProxyJump`.
///
/// Each hop of a comma-separated chain counts, with its `user@` and `:port`
/// removed, because that is the alias a `Host` block for it would carry.
fn jump_hosts(parsed: &SshConfigFile) -> BTreeSet<String> {
    parsed
        .entries
        .iter()
        .filter_map(|entry| entry.proxy_jump.as_deref())
        .flat_map(|spec| spec.split(','))
        // `ssh://[user@]host[:port]` is OpenSSH's URI spelling of the same
        // hop; unstripped, `ssh://hop` read as a host called `ssh`.
        .map(|hop| {
            let hop = hop.trim();
            hop.strip_prefix("ssh://").unwrap_or(hop)
        })
        .filter_map(JumpSpec::parse)
        .map(|jump| jump.host.to_ascii_lowercase())
        .collect()
}

/// Whether an alias is some other entry's `ProxyJump`, and so a bastion.
///
/// Tagged `no-exec` for the reason a login node is: a bastion is still worth a
/// `status` and a `ping`, but `run @all -- apt upgrade` reaching the one
/// machine every other connection goes through is the accident the proposal
/// exists to prevent. The doc comment on [`propose_inventory`] named jump
/// hosts as that hazard, and until that change only forges and login nodes were
/// caught.
fn jump_host(pattern: &str, jumps: &BTreeSet<String>) -> Option<String> {
    jumps.contains(&pattern.to_ascii_lowercase()).then(|| {
        format!(
            "{pattern:?} is the ProxyJump of another entry, so it is proposed no-exec: \
             visible to sync, status and ping, refused by run and submit, outside @all. \
             Delete the tag if you really run commands on the bastion itself."
        )
    })
}

/// Why a host entry should not be imported unreviewed.
fn suspicious(pattern: &str, entry: &SshConfigEntry) -> Option<String> {
    // `Host web-* !web-prod` excludes `web-prod` from the block; it is not a
    // host. Imported, `!web-prod` became a name nothing can address — `!` is
    // the host-set exclusion operator — and `ping @all` dialled `!web-prod:22`.
    if pattern.starts_with('!') {
        return Some(format!(
            "skipped: {pattern:?} is a negated pattern, which excludes hosts from a block rather than naming one"
        ));
    }
    if pattern.contains('*') || pattern.contains('?') {
        return Some(format!(
            "skipped: {pattern:?} is a wildcard, and a wildcard in the allowlist is not an allowlist"
        ));
    }
    let host = entry.hostname.as_deref().unwrap_or(pattern);
    // Host names are case-insensitive: `GITHUB.com` is still a forge.
    let lowered = host.to_ascii_lowercase();
    if FORGES.iter().any(|f| lowered.contains(f)) {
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
///
/// Text has no file to be relative to, so an `Include` here resolves against
/// the working directory; a face reading `~/.ssh/config` should load it with
/// [`SshConfigFile::load_lenient`] and call [`propose_host_from`].
#[must_use]
pub fn propose_host(ssh_config: &str, alias: &str) -> Option<Proposal> {
    propose_host_from(&SshConfigFile::parse(ssh_config), alias)
}

/// [`propose_host`] for an already loaded configuration.
///
/// The cockpit's add-host preview and write use this with the file loaded as
/// `config init` loads it, so an alias defined under `Include config.d/*` is
/// found there too, relative to `~/.ssh` rather than to wherever the cockpit
/// was started — and a bastion named only inside an include is still tagged.
#[must_use]
pub fn propose_host_from(parsed: &SshConfigFile, alias: &str) -> Option<Proposal> {
    let entry = parsed
        .entries
        .iter()
        .find(|entry| entry.patterns.iter().any(|p| p == alias))?;
    let mut out = String::new();
    let mut accepted = 0;
    let mut skipped = 0;
    let jumps = jump_hosts(parsed);
    render_host(&mut out, alias, entry, &jumps, &mut accepted, &mut skipped);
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

    #[test]
    fn local_execution_is_proposed_only_as_a_commented_block() {
        let proposal = propose_inventory("Host edge\n    HostName edge.example\n");
        assert!(
            proposal.rendered.contains("# [hosts.\"local\"]"),
            "{}",
            proposal.rendered
        );
        assert!(
            proposal.rendered.contains("# local = true"),
            "{}",
            proposal.rendered
        );
        assert!(
            !proposal.rendered.contains("\nlocal = true\n"),
            "{}",
            proposal.rendered
        );
        toml::from_str::<toml::Value>(&proposal.rendered).unwrap();
    }

    #[test]
    fn mixed_case_login_hints_and_jump_aliases_are_proposed_no_exec() {
        let login = propose_inventory("Host ACCESS-node\n    HostName ACCESS-node.example\n");
        assert!(
            login.rendered.contains("tags = [\"no-exec\"]"),
            "{}",
            login.rendered
        );

        let jump = propose_inventory("Host gateway\n\nHost worker\n    ProxyJump GATEWAY\n");
        let gateway = jump
            .rendered
            .split("[hosts.\"gateway\"]")
            .nth(1)
            .expect("the jump alias is proposed");
        assert!(gateway.contains("tags = [\"no-exec\"]"), "{}", gateway);
    }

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

    /// Host names are case-insensitive, so an upper-case forge name is still
    /// a forge and stays out of `@all`.
    #[test]
    fn a_forge_is_recognised_whatever_the_case_of_its_name() {
        let proposal =
            propose_inventory("Host gh\n  HostName GITHUB.com\nHost box\n  HostName 10.254.0.6\n");
        assert!(
            proposal
                .rendered
                .contains("looks like a code forge rather than a machine"),
            "{}",
            proposal.rendered
        );
        assert_eq!(proposal.skipped, 1, "{}", proposal.rendered);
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

    /// A host defined in an included file is proposed, as the transport
    /// would reach it; a missing include is said, not silently dropped.
    #[test]
    fn an_included_host_is_proposed_and_a_broken_include_is_said() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-propose-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("config.d")).unwrap();
        std::fs::write(
            dir.join("config.d/extra"),
            "Host pi\n    HostName 192.0.2.50\n",
        )
        .unwrap();
        let root = dir.join("config");
        std::fs::write(
            &root,
            "Include config.d/*\n\nHost nas\n    HostName 127.0.0.1\n",
        )
        .unwrap();
        let loaded = SshConfigFile::load_result(&root).unwrap();
        let proposal = propose_from_config(&loaded);
        assert!(
            proposal.rendered.contains("[hosts.\"pi\"]\naddr = \"pi\""),
            "{}",
            proposal.rendered
        );
        assert!(proposal.rendered.contains("[hosts.\"nas\"]"));
        assert_eq!(proposal.accepted, 2);

        let error = SshConfigFile::parse_with_base("Include missing-file\nHost a\n", &dir)
            .expect_err("the include is missing");
        let mut broken =
            SshConfigFile::parse_without_includes("Include missing-file\nHost a\n", &dir);
        broken.diagnostics.push(SshConfigDiagnostic::Include(error));
        let proposal = propose_from_config(&broken);
        assert!(
            proposal.rendered.contains("# skipped: SSH config include"),
            "{}",
            proposal.rendered
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The one-alias preview finds a host defined in an include, and tags a
    /// bastion the include names, when given the loaded file.
    #[test]
    fn one_alias_is_found_and_tagged_through_an_include() {
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-propose-host-from-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(dir.join("config.d")).unwrap();
        std::fs::write(
            dir.join("config.d/extra"),
            "Host pi\n    HostName 192.0.2.50\n    ProxyJump gate\n",
        )
        .unwrap();
        let root = dir.join("config");
        std::fs::write(
            &root,
            "Include config.d/*\nHost gate\n    HostName 192.0.2.1\n",
        )
        .unwrap();
        let loaded = SshConfigFile::load_lenient(&root).unwrap();
        let pi = propose_host_from(&loaded, "pi").expect("pi comes from the include");
        assert_eq!(pi.accepted, 1);
        let gate = propose_host_from(&loaded, "gate").unwrap();
        assert!(
            gate.rendered.contains("tags = [\"no-exec\"]"),
            "{}",
            gate.rendered
        );
        assert!(propose_host_from(&loaded, "nowhere").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A bastion named by another entry's `ProxyJump` is tagged no-exec, so
    /// `run @all` does not reach the machine every connection goes through.
    #[test]
    fn a_proxyjump_bastion_is_tagged_no_exec() {
        let proposal = propose_inventory(
            "Host bastion\n    HostName 192.0.2.1\n\nHost queue1\n    ProxyJump admin@bastion:2222\n",
        );
        let block = proposal
            .rendered
            .split("[hosts.\"bastion\"]")
            .nth(1)
            .expect("the bastion is still an entry");
        let block = block.split("[hosts.").next().unwrap_or_default();
        assert!(block.contains("tags = [\"no-exec\"]"), "{block}");
        assert!(block.contains("ProxyJump of another entry"), "{block}");
        let queue = proposal
            .rendered
            .split("[hosts.\"queue1\"]")
            .nth(1)
            .unwrap();
        assert!(queue.contains("tags = []"), "{queue}");
    }

    /// Every `ProxyJump` spelling of a jump target is recognised: a chain,
    /// `user@host:port`, and the `ssh://` URI form. (`ProxyCommand` is not
    /// parsed at all, so a bastion reached only through one is not tagged.)
    #[test]
    fn every_jump_spelling_tags_its_bastion() {
        let proposal = propose_inventory(
            "Host hop1\nHost hop2\nHost hop3\nHost hop4\nHost plain\n\
             Host a\n    ProxyJump deploy@hop1:2200,hop2\n\
             Host b\n    ProxyJump ssh://admin@hop3:22\n\
             Host c\n    ProxyJump ssh://hop4\n",
        );
        for hop in ["hop1", "hop2", "hop3", "hop4"] {
            let block = proposal
                .rendered
                .split(&format!("[hosts.\"{hop}\"]"))
                .nth(1)
                .unwrap_or_else(|| panic!("{hop}: {}", proposal.rendered));
            let block = block.split("[hosts.").next().unwrap_or_default();
            assert!(block.contains("tags = [\"no-exec\"]"), "{hop}: {block}");
        }
        let plain = proposal.rendered.split("[hosts.\"plain\"]").nth(1).unwrap();
        assert!(plain.split("[hosts.").next().unwrap().contains("tags = []"));
    }

    /// `Host web-* !web-prod` names no host called `!web-prod`.
    #[test]
    fn a_negated_pattern_is_never_a_live_entry() {
        let proposal = propose_inventory("Host web1 !web-prod\n    User deploy\n");
        assert!(
            proposal
                .rendered
                .contains("# skipped: \"!web-prod\" is a negated pattern"),
            "{}",
            proposal.rendered
        );
        assert!(!proposal.rendered.contains("addr = \"!web-prod\""));
        assert_eq!(proposal.accepted, 1);
    }

    /// An import past the default cap carries the `[limits]` block that would
    /// admit it, commented out, so first contact is not a dead end.
    #[test]
    fn an_import_past_the_cap_says_how_to_raise_it() {
        let text = (1..=70).fold(String::new(), |mut acc, n| {
            acc.push_str("Host node");
            acc.push_str(&n.to_string());
            acc.push('\n');
            acc
        });
        let proposal = propose_inventory(&text);
        assert!(
            proposal
                .rendered
                .contains("# [limits]\n# max_hosts_per_op = 70"),
            "{}",
            proposal.rendered
        );
        assert!(
            !propose_inventory(CONFIG)
                .rendered
                .contains("max_hosts_per_op")
        );
    }

    /// OpenSSH uses the first block for an alias, and a TOML table may appear
    /// only once: a repeated `Host` must not make `config init --write`
    /// produce an inventory its own parser refuses.
    #[test]
    fn a_repeated_alias_is_proposed_once() {
        let proposal = propose_inventory(
            "Host build\n  HostName first.example\nHost build\n  HostName second.example\n\
             Host gh\n  HostName github.com\nHost gh\n  HostName github.com\n",
        );
        assert_eq!(
            proposal.rendered.matches("[hosts.\"build\"]").count(),
            1,
            "{}",
            proposal.rendered
        );
        assert_eq!(
            proposal.rendered.matches("[hosts.\"gh\"]").count(),
            1,
            "{}",
            proposal.rendered
        );
        assert!(proposal.rendered.contains("first.example"));
        assert!(!proposal.rendered.contains("second.example"));
        assert_eq!((proposal.accepted, proposal.skipped), (1, 1));
        let (_, inventory) = crate::inventory::Inventory::from_toml(&proposal.rendered)
            .expect("the proposal parses as an inventory");
        assert_eq!(inventory.hosts().len(), 1);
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
