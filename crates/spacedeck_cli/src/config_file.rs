//! Finding, reading and bootstrapping the configuration file.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Resolves which configuration file to read.
///
/// An explicit `--config` wins, then `$SPACEDECK_CONFIG`, then the XDG
/// location.
///
/// # Errors
///
/// Returns a message when no home directory can be determined and no explicit
/// path was given.
pub fn path(explicit: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(p) = explicit {
        return Ok(p.to_path_buf());
    }
    if let Some(p) = std::env::var_os("SPACEDECK_CONFIG") {
        return Ok(PathBuf::from(p));
    }
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .ok_or_else(|| {
            "neither --config, $SPACEDECK_CONFIG, $XDG_CONFIG_HOME nor $HOME is set".to_owned()
        })?;
    Ok(base.join("spacedeck").join("config.toml"))
}

/// The user's `~/.ssh/config`, for `config init`.
#[must_use]
pub fn default_ssh_config() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default()
        .join(".ssh")
        .join("config")
}

/// Parses a duration written as `15s`, `250ms`, `2m`, `1h` or `0`.
#[must_use]
pub fn parse_duration(raw: &str) -> Option<Duration> {
    let raw = raw.trim();
    if raw == "0" {
        return Some(Duration::ZERO);
    }
    let split = raw.find(|c: char| !c.is_ascii_digit())?;
    let (digits, unit) = raw.split_at(split);
    let value: u64 = digits.parse().ok()?;
    match unit {
        "ms" => Some(Duration::from_millis(value)),
        "s" => Some(Duration::from_secs(value)),
        "m" => Some(Duration::from_secs(value * 60)),
        "h" => Some(Duration::from_secs(value * 3600)),
        _ => None,
    }
}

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
    let parsed = spacedeck::ssh::SshConfigFile::parse(ssh_config);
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
            if let Some(reason) = suspicious(pattern, entry) {
                skipped += 1;
                let _ = write!(out, "# {reason}\n# [hosts.{pattern:?}]\n");
                if let Some(h) = &entry.hostname {
                    let _ = writeln!(out, "# addr = {h:?}");
                }
                out.push('\n');
                continue;
            }
            accepted += 1;
            let _ = writeln!(out, "[hosts.{pattern:?}]");
            let addr = entry.hostname.clone().unwrap_or_else(|| pattern.clone());
            let _ = writeln!(out, "addr = {addr:?}");
            out.push_str("tags = []\n\n");
        }
    }

    Proposal {
        rendered: out,
        accepted,
        skipped,
    }
}

/// Host names that look like code forges rather than machines.
const FORGES: [&str; 5] = ["github", "gitlab", "bitbucket", "codeberg", "sr.ht"];

/// Why a host entry should not be imported unreviewed.
fn suspicious(pattern: &str, entry: &spacedeck::ssh::SshConfigEntry) -> Option<String> {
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    const SSH: &str = r"
Host edge
    HostName edge.example
Host github.com
    User git
Host *
    ForwardAgent yes
";

    #[test]
    fn an_ordinary_host_becomes_a_live_inventory_entry() {
        let p = propose_inventory(SSH);
        assert!(p.rendered.contains("[hosts.\"edge\"]"));
        assert!(p.rendered.contains("addr = \"edge.example\""));
        assert_eq!(p.accepted, 1);
    }

    #[test]
    fn a_wildcard_entry_is_never_imported_as_a_grant() {
        let p = propose_inventory(SSH);
        assert!(p.rendered.contains("# [hosts.\"*\"]"));
        assert!(p.rendered.contains("not an allowlist"));
    }

    #[test]
    fn a_forge_is_proposed_commented_out_with_a_reason() {
        let p = propose_inventory(SSH);
        assert!(p.rendered.contains("# [hosts.\"github.com\"]"));
        assert!(p.rendered.contains("code forge"));
        assert_eq!(p.skipped, 2);
    }

    #[test]
    fn the_proposal_is_valid_toml_once_parsed() {
        let p = propose_inventory(SSH);
        let parsed: toml::Value = toml::from_str(&p.rendered).unwrap();
        assert!(parsed.get("hosts").is_some());
    }

    #[test]
    fn durations_parse_in_the_documented_units() {
        assert_eq!(parse_duration("0"), Some(Duration::ZERO));
        assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("nonsense"), None);
    }

    #[test]
    fn an_explicit_config_path_wins_over_the_environment() {
        let explicit = Path::new("/tmp/explicit.toml");
        assert_eq!(path(Some(explicit)).unwrap(), explicit);
    }
}
