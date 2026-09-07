//! Lifting named variables out of this client's environment.
//!
//! `defaults.env_passthrough` names variables a job should inherit from the
//! machine that submitted it — an API key being the case it exists for. The
//! list was parsed, defaulted, and then read by nothing, so a fleet configured
//! to forward a key forwarded none: jobs ran without it, which for a logging
//! client means succeeding while recording nothing.
//!
//! # Why the value never appears anywhere but the job
//!
//! These are secrets by assumption. They travel the same channel every other
//! job environment value does — stdin, into a mode-0600 file on the target —
//! because a command string becomes a world-readable `/proc/<pid>/cmdline`.
//! Nothing here logs a value, and nothing puts one in an audit record
//! or a `--json` result; `config check` is where the honest caveat lives, that
//! a forwarded secret is plaintext at rest in the job directory for the
//! retention window.
//!
//! # Why this file is exempt from the environment catalog
//!
//! `cargo dev generate-all` walks the workspace for `env::var("…")` calls and
//! refuses any whose argument is not a literal, so `docs/reference/environment.md`
//! cannot silently miss one. This file reads names the *operator* supplied, and
//! those are configuration rather than part of the documented interface — the
//! thing the page has to name is `defaults.env_passthrough`, which it does.
//!
//! env-catalog: names come from configuration

use std::collections::BTreeMap;

/// Reads the named variables from this process's environment.
///
/// A name that is not set locally is **skipped**, not exported empty. The two
/// are different to the program receiving them: an empty `WANDB_API_KEY` looks
/// like a credential and fails somewhere deep inside a client library, while an
/// absent one takes the offline path that library already has.
#[must_use]
pub fn lift(names: &[String]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for name in names {
        if let Ok(value) = std::env::var(name) {
            out.insert(name.clone(), value);
        }
    }
    out
}

/// The names that were asked for and are not set here.
///
/// For `config check`, which is where a passthrough that will silently do
/// nothing should be visible — the alternative is discovering it from a job
/// that ran for six hours and logged nowhere.
#[must_use]
pub fn missing(names: &[String]) -> Vec<String> {
    names
        .iter()
        .filter(|name| std::env::var(name).is_err())
        .cloned()
        .collect()
}

/// The values for every name asked for, or the names that are not set here.
///
/// The two halves belong together: a face that lifts without checking sends a
/// command out with a credential silently absent, and the failure that
/// produces is minutes away from its cause. Returning the missing names rather
/// than a message lets each face word its own refusal — `--env` on the command
/// line, a field in the cockpit, a tool argument for an agent — while the rule
/// stays here.
///
/// # Errors
///
/// The names that are not set in this process's environment.
pub fn carried(names: &[String]) -> Result<BTreeMap<String, String>, Vec<String>> {
    let missing = missing(names);
    if missing.is_empty() {
        Ok(lift(names))
    } else {
        Err(missing)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// Set in every environment this runs in, and never set in any.
    ///
    /// Read rather than written: the crate forbids `unsafe`, and since Rust
    /// 2024 mutating the environment is unsafe — for the good reason that it
    /// races every other thread in the process, which in a test binary is all
    /// the other tests.
    const PRESENT: &str = "PATH";
    const ABSENT: &str = "SPACEDECK_ENV_THAT_IS_NEVER_SET_ANYWHERE";

    #[test]
    fn a_named_variable_is_lifted_and_an_unset_one_is_skipped() {
        let names = vec![PRESENT.to_owned(), ABSENT.to_owned()];
        let lifted = lift(&names);

        assert_eq!(
            lifted.get(PRESENT),
            std::env::var(PRESENT).ok().as_ref(),
            "the lifted value is this process's own"
        );
        // Skipped rather than exported empty. An empty credential is not an
        // absent one: it looks real to the library receiving it and fails
        // further in, where the cause is much harder to see.
        assert!(!lifted.contains_key(ABSENT));
        assert_eq!(lifted.len(), 1);

        assert_eq!(missing(&names), vec![ABSENT.to_owned()]);
    }

    #[test]
    fn an_empty_list_lifts_nothing_and_reports_nothing_missing() {
        assert!(lift(&[]).is_empty());
        assert!(missing(&[]).is_empty());
    }
}
