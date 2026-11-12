//! Resolving the client's base directories from the environment.
//!
//! The XDG Base Directory specification requires its variables to hold
//! absolute paths and tells an implementation to ignore a relative one. An
//! empty `XDG_CONFIG_HOME` read literally resolved `spacedeck/config.toml`
//! against the current directory, so `config init --write` wrote into whatever
//! directory it ran in. Every reader goes through here instead: an
//! empty or relative value counts as unset, and the documented `$HOME`
//! fallback applies, under the same rule.

use std::ffi::OsString;
use std::path::PathBuf;

/// `$HOME`, when it is an absolute path; `None` when unset, empty or
/// relative, so `~` never resolves against the working directory.
#[must_use]
pub fn home() -> Option<PathBuf> {
    absolute(std::env::var_os("HOME"))
}

/// `path` with a leading `~` or `~/` replaced by [`home`].
///
/// Returned unchanged when it starts with neither, and when there is no
/// home: an empty `HOME` would otherwise turn `~/x` into `/x`, and a
/// relative one into a path under the working directory. A caller that
/// cannot use an unexpanded `~` checks for it. Every face expands a local
/// path here, so the rule has one owner.
#[must_use]
pub fn expand_tilde(path: &str) -> String {
    expand_tilde_in(home().as_deref(), path)
}

fn expand_tilde_in(home: Option<&std::path::Path>, path: &str) -> String {
    let Some(home) = home else {
        return path.to_owned();
    };
    let home = home.to_string_lossy();
    if path == "~" {
        return home.into_owned();
    }
    match path.strip_prefix("~/") {
        Some(rest) => format!("{home}/{rest}"),
        None => path.to_owned(),
    }
}

/// `$XDG_CONFIG_HOME`, else `$HOME/.config`.
#[must_use]
pub fn config_home() -> Option<PathBuf> {
    resolve(
        std::env::var_os("XDG_CONFIG_HOME"),
        std::env::var_os("HOME"),
        ".config",
    )
}

/// `$XDG_STATE_HOME`, else `$HOME/.local/state`.
#[must_use]
pub fn state_home() -> Option<PathBuf> {
    resolve(
        std::env::var_os("XDG_STATE_HOME"),
        std::env::var_os("HOME"),
        ".local/state",
    )
}

fn absolute(value: Option<OsString>) -> Option<PathBuf> {
    let path = PathBuf::from(value?);
    path.is_absolute().then_some(path)
}

fn resolve(xdg: Option<OsString>, home: Option<OsString>, under_home: &str) -> Option<PathBuf> {
    absolute(xdg).or_else(|| absolute(home).map(|home| home.join(under_home)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[allow(clippy::unnecessary_wraps)] // every caller wants the `Option`
    fn os(value: &str) -> Option<OsString> {
        Some(OsString::from(value))
    }

    #[test]
    fn a_leading_tilde_expands_only_against_an_absolute_home() {
        let home = absolute(os("/private/home"));
        for (path, expanded) in [
            ("~", "/private/home"),
            ("~/x/y", "/private/home/x/y"),
            ("~other/x", "~other/x"),
            ("x/~/y", "x/~/y"),
            ("/abs", "/abs"),
        ] {
            assert_eq!(expand_tilde_in(home.as_deref(), path), expanded, "{path}");
        }
        // No home, an empty one and a relative one all leave the path alone.
        for home in [None, os(""), os("relative")] {
            let home = absolute(home);
            for path in ["~", "~/x"] {
                assert_eq!(expand_tilde_in(home.as_deref(), path), path, "{home:?}");
            }
        }
    }

    /// Per variable: an empty value reads as unset and the `$HOME`
    /// fallback applies.
    #[test]
    fn an_empty_xdg_value_falls_back_to_home() {
        for under in [".config", ".local/state"] {
            assert_eq!(
                resolve(os(""), os("/private/home"), under),
                Some(PathBuf::from("/private/home").join(under)),
                "{under}"
            );
        }
    }

    #[test]
    fn a_relative_xdg_value_falls_back_to_home() {
        for under in [".config", ".local/state"] {
            assert_eq!(
                resolve(os("relative/dir"), os("/private/home"), under),
                Some(PathBuf::from("/private/home").join(under)),
                "{under}"
            );
        }
    }

    #[test]
    fn an_absolute_xdg_value_wins() {
        assert_eq!(
            resolve(os("/private/xdg"), os("/private/home"), ".config"),
            Some(PathBuf::from("/private/xdg"))
        );
    }

    /// An empty or relative `$HOME` is no fallback either: joining onto it
    /// would land in the current directory again.
    #[test]
    fn an_unusable_home_leaves_the_directory_unavailable() {
        for home in [None, os(""), os("relative/home")] {
            assert_eq!(resolve(os(""), home.clone(), ".config"), None, "{home:?}");
            assert_eq!(
                resolve(None, home.clone(), ".local/state"),
                None,
                "{home:?}"
            );
        }
    }
}
