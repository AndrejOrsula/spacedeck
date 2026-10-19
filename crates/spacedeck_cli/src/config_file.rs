//! Finding, reading and bootstrapping the configuration file.
//!
//! The inventory *proposer* used to live here and now lives in
//! `spacedeck::propose`, because the cockpit's host proposer has to produce the
//! byte-identical block — two implementations of "what belongs in an allowlist"
//! is one too many.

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
    // Empty reads as unset, as for the XDG variables: a literal empty
    // path would resolve against whatever directory the command ran in.
    if let Some(p) = std::env::var_os("SPACEDECK_CONFIG").filter(|p| !p.is_empty()) {
        return Ok(PathBuf::from(p));
    }
    let base = spacedeck::paths::config_home().ok_or_else(|| {
        "neither --config, $SPACEDECK_CONFIG, an absolute $XDG_CONFIG_HOME nor an absolute $HOME \
         is set"
            .to_owned()
    })?;
    Ok(base.join("spacedeck").join("config.toml"))
}

// Re-exported rather than reimplemented: the cockpit's host proposer has to
// produce the byte-identical block, and two implementations of "what belongs
// in an allowlist" is one too many.
// `config init` itself calls `propose_from_config` with the loaded file.
#[cfg(test)]
pub use spacedeck::propose::propose_inventory;

/// The user's `~/.ssh/config`, for `config init`.
#[must_use]
pub fn default_ssh_config() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default()
        .join(".ssh")
        .join("config")
}

/// Loads an SSH configuration for listing its hosts, `Include` followed
/// relative to the including file as `ssh` follows it.
///
/// Lenient about includes: one that is missing, unreadable or cyclic is kept
/// as a diagnostic and every other file is still read, so `config init` names
/// what it could not follow and still proposes what it could, and `config
/// check` still recognises every alias defined elsewhere. Reading the root
/// text alone — what both did before — made every alias under
/// `Include config.d/*` look unknown, and `config check` then advised
/// replacing it with an address, which drops its `User`, `Port` and
/// `ProxyJump`.
///
/// `None` when the root file cannot be read at all.
#[must_use]
pub fn load_ssh_config(path: &Path) -> Option<spacedeck::ssh::SshConfigFile> {
    std::fs::metadata(path).ok()?;
    spacedeck::ssh::SshConfigFile::load_lenient(path).ok()
}

/// Parses a duration written as `15s`, `250ms`, `2m`, `1h` or `0`.
///
/// The core's parser, so that the command line and the configuration file
/// cannot come to disagree about what `2m` is.
#[must_use]
pub fn parse_duration(raw: &str) -> Option<Duration> {
    spacedeck::inventory::parse_duration(raw)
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
        assert_eq!(p.accepted, 1);
    }

    #[test]
    fn the_alias_is_imported_and_not_the_hostname_it_resolves_to() {
        // Importing `edge.example` would match no `Host` block, so the alias's
        // own User, Port, ProxyJump and IdentityFile would all be dropped —
        // an import that reads correctly and then logs in as the wrong user.
        let p = propose_inventory(SSH);
        assert!(p.rendered.contains("addr = \"edge\""), "{}", p.rendered);
        assert!(
            !p.rendered.contains("addr = \"edge.example\""),
            "{}",
            p.rendered
        );
        // The resolution is still shown, as a comment, so a reader can see it.
        assert!(p.rendered.contains("resolves this to edge.example"));
    }

    #[test]
    fn a_wildcard_entry_is_never_imported_as_a_grant() {
        let p = propose_inventory(SSH);
        assert!(p.rendered.contains("# [hosts.\"*\"]"));
        assert!(p.rendered.contains("not an allowlist"));
    }

    #[test]
    fn a_shared_login_node_is_imported_tagged_rather_than_skipped() {
        // The CLI spec says HPC clusters "may appear tagged no-exec — visible to sync,
        // refused by run/submit and excluded from @all". The import put
        // them in with `tags = []`, so `run --on @all` fanned a command across
        // an institution's front-end — the accident the forge check exists for,
        // with a bigger audience. Tagged and not skipped, because a login node
        // is still a sync destination.
        let p = propose_inventory(
            "Host hpc1-cluster\n  HostName login.hpc1.example\n\
             Host titan-01\n  HostName login.titan.example\n\
             Host edge\n  HostName edge.example\n",
        );
        assert_eq!(p.accepted, 3, "none of these is skipped");
        for host in ["hpc1-cluster", "titan-01"] {
            let block = p
                .rendered
                .split(&format!("[hosts.{host:?}]"))
                .nth(1)
                .unwrap_or_default();
            let block = block.split("[hosts.").next().unwrap_or_default();
            assert!(
                block.contains("tags = [\"no-exec\"]"),
                "{host} should be proposed no-exec: {block}"
            );
        }
        // And an ordinary machine is untouched.
        let edge = p
            .rendered
            .split("[hosts.\"edge\"]")
            .nth(1)
            .unwrap_or_default();
        assert!(edge.contains("tags = []"), "{edge}");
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
