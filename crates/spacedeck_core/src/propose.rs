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

use crate::inventory::{self, Limits};
use crate::ssh::{JumpSpec, SshConfigDiagnostic, SshConfigFile};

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
    let mut exec_accepted = 0;
    let mut skipped = 0;

    out.push_str(
        "# Proposed from ~/.ssh/config by `spacedeck config init`.\n\
         # Review before enabling: this file is the host allowlist.\n\
         # Skipped entries stay commented out.\n\n",
    );

    out.push_str(
        "# Local is opt-in; omit addr. Review account-level file and process access:\n# [hosts.\"local\"]\n# local = true\n\n",
    );

    for diagnostic in &parsed.diagnostics {
        if let SshConfigDiagnostic::Include(error) = diagnostic {
            let _ = writeln!(
                out,
                "# skipped: {error}. Spacedeck will not connect until you fix the include. Rerun `config init`.\n"
            );
        }
    }

    let jumps = jump_hosts(parsed);
    let mut proxy_programs: BTreeSet<String> = BTreeSet::new();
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
            if parsed.first_applicable_entry(pattern).is_none() {
                if suspicious(pattern, entry.hostname.as_deref()).is_some() {
                    render_host(
                        &mut out,
                        pattern,
                        entry.hostname.as_deref(),
                        &jumps,
                        &mut accepted,
                        &mut skipped,
                    );
                } else {
                    skipped += 1;
                    let _ = write!(
                        out,
                        "# skipped: {pattern:?} is inside a conditional SSH block or negation that does not apply to it\n\
                         # [hosts.{pattern:?}]\n\n"
                    );
                }
                continue;
            }
            let accepted_before = accepted;
            let hostname = effective_hostname(parsed, pattern);
            if render_host(
                &mut out,
                pattern,
                hostname.as_deref(),
                &jumps,
                &mut accepted,
                &mut skipped,
            ) {
                exec_accepted += 1;
            }
            if accepted > accepted_before {
                collect_proxy_programs(parsed, pattern, &mut proxy_programs);
            }
        }
    }

    if !proxy_programs.is_empty() {
        let formatted: Vec<String> = proxy_programs
            .iter()
            .map(|program| toml::Value::String(program.clone()).to_string())
            .collect();
        let _ = write!(
            out,
            "# ProxyCommand programs referenced by proposed hosts stay disabled until you\n\
             # review and uncomment them: reaching a host does not grant running a local program.\n\
             # [ssh]\n\
             # proxy_commands = [{}]\n\n",
            formatted.join(", ")
        );
    }

    // The default cap is what the first contact the README suggests,
    // `ping @all --accept-new`, meets first. An import larger than the cap
    // produced an inventory that refused its own `@all` with no `[limits]`
    // block in the file to edit, so the proposal carries one, commented out,
    // with the size that would admit this fleet.
    let cap = Limits::default().max_hosts_per_op;
    if exec_accepted > cap {
        let _ = write!(
            out,
            "# {exec_accepted} hosts exceed the default cap of {cap} per operation. Narrow the set or raise the cap deliberately.\n\
             # [limits]\n\
             # max_hosts_per_op = {exec_accepted}\n\n"
        );
    }

    Proposal {
        rendered: out,
        accepted,
        skipped,
    }
}

fn effective_hostname(parsed: &SshConfigFile, pattern: &str) -> Option<String> {
    let resolved = parsed.resolve(pattern, "");
    (resolved.hostname != pattern).then_some(resolved.hostname)
}

/// One host's proposed block, appended to `out`.
///
/// The single copy of what an entry looks like, so a preview and a write cannot
/// disagree about it.
fn render_host(
    out: &mut String,
    pattern: &str,
    hostname: Option<&str>,
    jumps: &BTreeSet<String>,
    accepted: &mut usize,
    skipped: &mut usize,
) -> bool {
    if let Some(reason) = suspicious(pattern, hostname) {
        *skipped += 1;
        let _ = write!(out, "# {reason}\n# [hosts.{pattern:?}]\n");
        if let Some(h) = hostname {
            let _ = writeln!(out, "# addr = {h:?}");
        }
        out.push('\n');
        return false;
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
    if let Some(hostname) = hostname
        && hostname != pattern
    {
        let _ = writeln!(out, "# ~/.ssh/config resolves this to {hostname}");
    }
    if let Some(reason) =
        shared_login_node(pattern, hostname).or_else(|| jump_host(pattern, hostname, jumps))
    {
        let _ = writeln!(out, "# {reason}");
        out.push_str("tags = [\"no-exec\"]\n\n");
        false
    } else {
        out.push_str("tags = []\n\n");
        true
    }
}

fn collect_proxy_programs(parsed: &SshConfigFile, alias: &str, programs: &mut BTreeSet<String>) {
    if let Some(program) = parsed.proxy_command_program(alias) {
        programs.insert(program);
    }
    if let Some(jump) = parsed.resolve(alias, "").proxy_jump
        && let Some(program) = parsed.proxy_command_program(&jump.host)
    {
        programs.insert(program);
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
fn shared_login_node(pattern: &str, hostname: Option<&str>) -> Option<String> {
    let host = hostname.unwrap_or(pattern);
    let host = host.to_ascii_lowercase();
    let pattern = pattern.to_ascii_lowercase();
    let hint = LOGIN_NODE_HINTS
        .iter()
        .find(|h| host.contains(**h) || pattern.contains(**h))?;
    Some(format!(
        "{hint:?}: likely shared login node. `no-exec` blocks `run` and `submit` and excludes this host from `@all` execution. \
         You can still sync or check status. Remove the tag only if you own this host."
    ))
}

fn collect_jump_spec(spec: &str, jumps: &mut BTreeSet<String>) {
    for hop in spec.split(',') {
        let hop = hop.trim();
        if let Some(jump) = JumpSpec::parse(hop) {
            jumps.insert(jump.host.to_ascii_lowercase());
        }
    }
}

/// Every host named as a hop in some entry's `ProxyJump`.
///
/// Each hop of a comma-separated chain counts, with its `user@` and `:port`
/// removed, because that is the alias a `Host` block for it would carry.
fn jump_hosts(parsed: &SshConfigFile) -> BTreeSet<String> {
    let mut jumps = BTreeSet::new();
    for entry in &parsed.entries {
        if let Some(spec) = entry.proxy_jump.as_deref() {
            collect_jump_spec(spec, &mut jumps);
        }
        for pattern in &entry.patterns {
            let hostname = effective_hostname(parsed, pattern);
            if suspicious(pattern, hostname.as_deref()).is_some() {
                continue;
            }
            if let Some(spec) = parsed.effective_proxy_jump(pattern) {
                collect_jump_spec(&spec, &mut jumps);
            }
        }
    }
    jumps
}

/// Whether an alias is some other entry's `ProxyJump`, and so a bastion.
///
/// Tagged `no-exec` for the reason a login node is: a bastion is still worth a
/// `status` and a `ping`, but `run @all -- apt upgrade` reaching the one
/// machine every other connection goes through is the accident the proposal
/// exists to prevent. The doc comment on [`propose_inventory`] named jump
/// hosts as that hazard, and until that change only forges and login nodes were
/// caught.
fn jump_host(pattern: &str, hostname: Option<&str>, jumps: &BTreeSet<String>) -> Option<String> {
    let matches_pattern = jumps.contains(&pattern.to_ascii_lowercase());
    let matches_hostname = hostname.is_some_and(|h| jumps.contains(&h.to_ascii_lowercase()));
    (matches_pattern || matches_hostname).then(|| {
        format!(
            "{pattern:?} is another entry's ProxyJump. `no-exec` blocks `run` and `submit` and excludes this host from `@all` execution. \
             You can still sync, check status and ping it. Remove the tag only if you own this host."
        )
    })
}

/// Why a host entry should not be imported unreviewed.
fn suspicious(pattern: &str, hostname: Option<&str>) -> Option<String> {
    // `Host web-* !web-prod` excludes `web-prod` from the block; it is not a
    // host. Imported, `!web-prod` became a name nothing can address — `!` is
    // the host-set exclusion operator — and `ping @all` dialled `!web-prod:22`.
    if pattern.starts_with('!') {
        return Some(format!(
            "skipped: {pattern:?} excludes a host; it does not name one"
        ));
    }
    if pattern.contains('*') || pattern.contains('?') {
        return Some(format!(
            "skipped: {pattern:?} is a wildcard; add specific host names instead"
        ));
    }
    if pattern.contains('[') || pattern.contains(']') {
        return Some(format!(
            "skipped: {pattern:?} contains brackets, which inventory expands as a rangeset instead of a literal SSH alias"
        ));
    }
    if let Some(reason) = inventory::proposed_host_refusal(pattern) {
        return Some(format!("skipped: {pattern:?} {reason}"));
    }
    let host = hostname.unwrap_or(pattern);
    // Host names are case-insensitive: `GITHUB.com` is still a forge.
    let lowered = host.to_ascii_lowercase();
    if FORGES.iter().any(|f| lowered.contains(f)) {
        return Some(format!(
            "skipped: {host:?} looks like a code forge; add it only if it is a host you run commands on"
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
    let hostname = if parsed.first_applicable_entry(alias).is_some() {
        effective_hostname(parsed, alias)
    } else {
        let entry = parsed.entries.iter().find(|entry| {
            entry.patterns.iter().any(|p| p == alias)
                && suspicious(alias, entry.hostname.as_deref()).is_some()
        })?;
        entry.hostname.clone()
    };
    let mut out = String::new();
    let mut accepted = 0;
    let mut skipped = 0;
    let jumps = jump_hosts(parsed);
    render_host(
        &mut out,
        alias,
        hostname.as_deref(),
        &jumps,
        &mut accepted,
        &mut skipped,
    );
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
    use crate::inventory::Inventory;
    use std::{fs, process};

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
                .contains("looks like a code forge; add it only"),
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
                .contains("looks like a code forge; add it only"),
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
            .join(format!("spacedeck-propose-{}", process::id()));
        fs::create_dir_all(dir.join("config.d")).unwrap();
        fs::write(
            dir.join("config.d/extra"),
            "Host pi\n    HostName 192.0.2.50\n",
        )
        .unwrap();
        let root = dir.join("config");
        fs::write(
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
        let _ = fs::remove_dir_all(&dir);
    }

    /// The one-alias preview finds a host defined in an include, and tags a
    /// bastion the include names, when given the loaded file.
    #[test]
    fn one_alias_is_found_and_tagged_through_an_include() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-propose-host-from-{}", process::id()));
        fs::create_dir_all(dir.join("config.d")).unwrap();
        fs::write(
            dir.join("config.d/extra"),
            "Host pi\n    HostName 192.0.2.50\n    ProxyJump gate\n",
        )
        .unwrap();
        let root = dir.join("config");
        fs::write(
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
        let _ = fs::remove_dir_all(&dir);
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
        assert!(block.contains("another entry's ProxyJump"), "{block}");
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
                .contains("# skipped: \"!web-prod\" excludes a host"),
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
        let (_, inventory) =
            Inventory::from_toml(&proposal.rendered).expect("the proposal parses as an inventory");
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

    #[test]
    fn proxy_commands_referenced_by_accepted_or_jump_hosts_are_proposed_commented_out() {
        let proposal = propose_inventory(
            "Host *.teleport.example\n    ProxyCommand /usr/local/bin/tsh proxy ssh %r@%h:%p\n\
             Host gh\n    HostName github.com\n    ProxyCommand /usr/bin/skipped-forge-proxy %h %p\n\
             Host ws\n    HostName ws.teleport.example\n\
             Host lab\n    HostName 10.0.0.5\n    ProxyJump gw.teleport.example\n\
             Host custom\n    ProxyCommand /opt/bin/custom-proxy %h %p\n\
             Host rel\n    ProxyCommand nc %h %p\n",
        );
        assert!(
            proposal.rendered.contains(
                "# [ssh]\n# proxy_commands = [\"/opt/bin/custom-proxy\", \"/usr/local/bin/tsh\"]"
            ),
            "{}",
            proposal.rendered
        );
        assert!(
            !proposal.rendered.contains("skipped-forge-proxy"),
            "skipped forge ProxyCommand must not be proposed: {}",
            proposal.rendered
        );
        let (config, _) =
            Inventory::from_toml(&proposal.rendered).expect("proposal parses with [ssh] commented");
        assert!(
            config.ssh.proxy_commands.is_empty(),
            "proposed proxy_commands stay disabled until uncommented"
        );
        let uncommented = proposal
            .rendered
            .replace("# [ssh]\n# proxy_commands = ", "[ssh]\nproxy_commands = ");
        let (enabled, _) =
            Inventory::from_toml(&uncommented).expect("uncommented [ssh] block parses cleanly");
        assert_eq!(
            enabled.ssh.proxy_commands,
            vec!["/opt/bin/custom-proxy", "/usr/local/bin/tsh"]
        );
        assert!(
            !propose_inventory(CONFIG)
                .rendered
                .contains("proxy_commands"),
            "configs without ProxyCommand emit no [ssh] block"
        );
    }

    #[test]
    fn match_selected_bastion_is_tagged_no_exec() {
        let proposal = propose_inventory(
            "Host node\n    HostName node.internal\n\
             Host gateway\n    HostName gw.internal\n    ProxyCommand /opt/bin/tsh proxy ssh %r@%h:%p\n\
             Match host node.internal\n    ProxyJump gateway\n",
        );
        let gw_block = proposal
            .rendered
            .split("[hosts.\"gateway\"]")
            .nth(1)
            .expect("gateway is proposed");
        assert!(
            gw_block.contains("tags = [\"no-exec\"]"),
            "bastion selected through Match must be tagged no-exec:\n{gw_block}"
        );
    }

    #[test]
    fn conditional_unreachable_and_bracketed_ssh_aliases_are_skipped_by_proposal() {
        let dir = spacedeck_test_support::ScratchDir::new("propose-cond-brackets");
        let inc = dir.path().join("hidden.conf");
        fs::write(
            &inc,
            "Host hidden\n  HostName private.example\n  ProxyCommand /opt/bin/tsh proxy ssh %h\n",
        )
        .unwrap();
        let root = dir.path().join("config");
        fs::write(
            &root,
            format!(
                "Host outer\n  HostName outer.example\n  Include {}\n\
                 Host node[1-3]\n  HostName literal.example\n\
                 Host selfneg !selfneg\n  HostName never.example\n",
                inc.display()
            ),
        )
        .unwrap();
        let parsed = SshConfigFile::load_lenient(&root).unwrap();
        let proposal = propose_from_config(&parsed);
        assert_eq!(proposal.accepted, 1, "{}", proposal.rendered);
        assert!(
            proposal.rendered.contains("[hosts.\"outer\"]"),
            "{}",
            proposal.rendered
        );
        assert!(
            !proposal.rendered.contains("\n[hosts.\"hidden\"]"),
            "unreachable conditional alias must not be enabled:\n{}",
            proposal.rendered
        );
        assert!(
            !proposal.rendered.contains("\n[hosts.\"node[1-3]\"]"),
            "bracketed literal SSH alias must not be expanded as inventory rangeset:\n{}",
            proposal.rendered
        );
        assert!(
            !proposal.rendered.contains("\n[hosts.\"selfneg\"]"),
            "self-negated SSH alias must not be enabled:\n{}",
            proposal.rendered
        );
        assert!(propose_host_from(&parsed, "hidden").is_none());
        let (_, inv) = Inventory::from_toml(&proposal.rendered).unwrap();
        assert_eq!(
            inv.hosts()
                .iter()
                .map(|h| h.name.as_str())
                .collect::<Vec<_>>(),
            vec!["outer"]
        );
    }

    #[test]
    fn safety_classification_uses_effective_hostname_from_conditional_include() {
        let dir = spacedeck_test_support::ScratchDir::new("propose-effective-hostname");
        let inc_login = dir.path().join("login.conf");
        fs::write(&inc_login, "HostName login.cluster.example\n").unwrap();
        let inc_forge = dir.path().join("forge.conf");
        fs::write(&inc_forge, "HostName github.com\n").unwrap();
        let root = dir.path().join("config");
        fs::write(
            &root,
            format!(
                "Host hpc\n  Include {}\n\
                 Host code\n  Include {}\n",
                inc_login.display(),
                inc_forge.display()
            ),
        )
        .unwrap();
        let parsed = SshConfigFile::load_lenient(&root).unwrap();
        let proposal = propose_from_config(&parsed);
        assert_eq!(proposal.accepted, 1, "{}", proposal.rendered);
        assert_eq!(proposal.skipped, 1, "{}", proposal.rendered);
        let hpc_block = proposal
            .rendered
            .split("[hosts.\"hpc\"]")
            .nth(1)
            .expect("hpc proposed");
        assert!(
            hpc_block.contains("tags = [\"no-exec\"]"),
            "shared login HostName from Include must be tagged no-exec:\n{hpc_block}"
        );
        assert!(
            !proposal.rendered.contains("\n[hosts.\"code\"]"),
            "forge HostName from Include must be skipped:\n{}",
            proposal.rendered
        );
        let single = propose_host_from(&parsed, "hpc").expect("hpc proposed");
        assert!(single.rendered.contains("tags = [\"no-exec\"]"));
    }

    #[test]
    fn propose_classifies_conditional_include_proxy_jump_and_collects_proxy_command() {
        let dir = spacedeck_test_support::ScratchDir::new("propose-include-jump-proxy");
        let inc_jump = dir.path().join("jump.conf");
        fs::write(&inc_jump, "ProxyJump bastion\n").unwrap();
        let inc_proxy = dir.path().join("proxy.conf");
        fs::write(&inc_proxy, "ProxyCommand /usr/bin/nc %h %p\n").unwrap();
        let root = dir.path().join("config");
        fs::write(
            &root,
            format!(
                "Host bastion\n  HostName 198.51.100.1\n  Include {}\n\
                 Host gateway\n  HostName gw.internal\n\
                 Host inner\n  HostName 198.51.100.2\n  Include {}\n\
                 Host deep\n  HostName 198.51.100.3\n  ProxyJump gw.internal\n",
                inc_proxy.display(),
                inc_jump.display(),
            ),
        )
        .unwrap();
        let parsed = SshConfigFile::load_lenient(&root).unwrap();
        let proposal = propose_from_config(&parsed);
        assert_eq!(proposal.accepted, 4, "{}", proposal.rendered);
        let bastion_block = proposal
            .rendered
            .split("[hosts.\"bastion\"]")
            .nth(1)
            .expect("bastion proposed")
            .split("[hosts.\"gateway\"]")
            .next()
            .unwrap();
        assert!(
            bastion_block.contains("tags = [\"no-exec\"]"),
            "bastion referenced via conditional Include ProxyJump must be tagged no-exec:\n{bastion_block}"
        );
        let gateway_block = proposal
            .rendered
            .split("[hosts.\"gateway\"]")
            .nth(1)
            .expect("gateway proposed")
            .split("[hosts.\"inner\"]")
            .next()
            .unwrap();
        assert!(
            gateway_block.contains("tags = [\"no-exec\"]"),
            "gateway referenced via HostName in ProxyJump must be tagged no-exec:\n{gateway_block}"
        );
        assert!(
            proposal
                .rendered
                .contains("# proxy_commands = [\"/usr/bin/nc\"]"),
            "ProxyCommand from conditional Include must be suggested:\n{}",
            proposal.rendered
        );
    }
}
