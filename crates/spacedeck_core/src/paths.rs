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
