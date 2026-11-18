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
//! # Why the dynamic reads are exempt from the environment catalog
//!
//! `cargo dev generate-all` walks the workspace for `env::var("…")` calls and
//! refuses any whose argument is not a literal, so `docs/reference/environment.md`
//! cannot silently miss one. The functions here that read names the
//! *operator* supplied carry its marker in their doc comments: those names are
//! configuration rather than part of the documented interface — the thing the
//! page has to name is `defaults.env_passthrough`, which it does. Any other
//! read in this file is still held to the literal-name rule.

use crate::{render, token};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter};
use std::{env, fmt};

/// One captured view of the submitter's passthrough environment.
///
/// The snapshot is taken before an authority claim or gang admission. It is
/// deliberately opaque: values are used only to build the private job stdin
/// frame, while the internal fingerprint binds both presence and contents to
/// the durable submission identity. `Debug` never prints values.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct CapturedEnvironment {
    values: BTreeMap<String, Option<String>>,
}

impl Debug for CapturedEnvironment {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let states: Vec<_> = self
            .values
            .iter()
            .map(|(name, value)| (name, value.is_some()))
            .collect();
        formatter
            .debug_struct("CapturedEnvironment")
            .field("variables", &states)
            .finish()
    }
}

impl CapturedEnvironment {
    /// Captures every requested name exactly once.
    ///
    /// env-catalog: names come from configuration
    #[must_use]
    pub fn capture(names: &[String]) -> Self {
        let values = names
            .iter()
            .map(|name| (name.clone(), env::var(name).ok()))
            .collect();
        Self { values }
    }

    /// Applies present values to a job environment without overriding an
    /// explicit manifest value. An unset name remains absent; an explicitly
    /// empty value remains present and empty.
    #[cfg(any(feature = "system", test))]
    pub(crate) fn apply_to(&self, environment: &mut BTreeMap<String, String>) {
        for (name, value) in &self.values {
            if let Some(value) = value {
                environment
                    .entry(name.clone())
                    .or_insert_with(|| value.clone());
            }
        }
    }

    /// Returns a digest over names, presence, and values.
    ///
    /// This is the only representation of passthrough values that enters
    /// owner or submission metadata. Length-prefixed fields distinguish an
    /// unset variable from one set to the empty string.
    #[must_use]
    pub(crate) fn fingerprint(&self) -> String {
        let fields: Vec<_> = self
            .values
            .iter()
            .map(|(name, value)| {
                let mut encoded = Vec::with_capacity(
                    value
                        .as_ref()
                        .map_or(1, |value| value.len().saturating_add(1)),
                );
                match value {
                    Some(value) => {
                        encoded.push(1);
                        encoded.extend_from_slice(value.as_bytes());
                    }
                    None => encoded.push(0),
                }
                (format!("env:{name}"), encoded)
            })
            .collect();
        let references: Vec<_> = fields
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_slice()))
            .collect();
        token::fingerprint_fields(&references)
    }
}

/// Reads the named variables from this process's environment.
///
/// env-catalog: names come from configuration
///
/// A name that is not set locally is **skipped**, not exported empty. The two
/// are different to the program receiving them: an empty `WANDB_API_KEY` looks
/// like a credential and fails somewhere deep inside a client library, while an
/// absent one takes the offline path that library already has.
#[must_use]
pub fn lift(names: &[String]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for name in names {
        if let Ok(value) = env::var(name) {
            out.insert(name.clone(), value);
        }
    }
    out
}

/// The names that were asked for and are not set here.
///
/// env-catalog: names come from configuration
///
/// For `config check`, which is where a passthrough that will silently do
/// nothing should be visible — the alternative is discovering it from a job
/// that ran for six hours and logged nowhere.
#[must_use]
pub fn missing(names: &[String]) -> Vec<String> {
    names
        .iter()
        .filter(|name| env::var(name).is_err())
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
    use std::env;

    fn captured(value: Option<&str>) -> CapturedEnvironment {
        CapturedEnvironment {
            values: BTreeMap::from([("SECRET".to_owned(), value.map(str::to_owned))]),
        }
    }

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
            env::var("PATH").ok().as_ref(),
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

    #[test]
    fn snapshot_fingerprint_distinguishes_unset_and_empty() {
        assert_ne!(
            captured(None).fingerprint(),
            captured(Some("")).fingerprint()
        );
        assert_ne!(
            captured(Some("")).fingerprint(),
            captured(Some("value")).fingerprint()
        );
    }

    #[test]
    fn snapshot_debug_does_not_contain_values() {
        let debug = format!("{:?}", captured(Some("do-not-print")));
        assert!(!debug.contains("do-not-print"));
        assert!(debug.contains("SECRET"));
    }

    #[test]
    fn snapshot_does_not_override_an_explicit_manifest_value() {
        let mut environment = BTreeMap::from([("SECRET".to_owned(), "manifest".to_owned())]);
        captured(Some("lifted")).apply_to(&mut environment);
        assert_eq!(environment.get("SECRET"), Some(&"manifest".to_owned()));
    }
}

/// Maximum entries in an explicitly supplied remote environment.
pub const MAX_SECRET_ENV_ENTRIES: usize = 256;
/// Maximum combined bytes of names and values in an explicit environment.
pub const MAX_SECRET_ENV_BYTES: usize = 1 << 20;

/// Explicit environment values sent privately to a run endpoint.
///
/// This is distinct from native environment-name passthrough: a server never
/// looks up names supplied by a browser in its own process environment. Wire
/// serialization intentionally contains the values; public plans, audit entries
/// and diagnostics must use [`Self::names`] instead. Debug formatting is redacted.
#[derive(Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(transparent))]
#[cfg_attr(
    feature = "schema",
    schemars(extend(
        "maxProperties" = MAX_SECRET_ENV_ENTRIES,
        "propertyNames" = {
            "allOf": [
                {"pattern": "^[A-Za-z_][A-Za-z0-9_]*$"},
                {"not": {"pattern": "^__sd_"}}
            ]
        },
        "additionalProperties" = {"type": "string", "pattern": r"^[^\u0000]*$"}
    ))
)]
pub struct SecretEnvironment(BTreeMap<String, String>);

impl SecretEnvironment {
    /// Validates explicit values without replacing duplicate assignments.
    ///
    /// # Errors
    ///
    /// Returns [`SecretEnvironmentError`] for invalid or reserved names, NUL
    /// values, duplicate names, or an environment exceeding its input budget.
    pub fn new(
        assignments: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, SecretEnvironmentError> {
        let mut environment = Self::default();
        let mut bytes = 0usize;
        for (name, value) in assignments {
            if !render::is_portable_env_name(&name)
                || name.starts_with(render::RESERVED_INTERNAL_ENV_PREFIX)
            {
                return Err(SecretEnvironmentError::InvalidName);
            }
            if value.contains('\0') {
                return Err(SecretEnvironmentError::InvalidValue { name });
            }
            if environment.0.contains_key(&name) {
                return Err(SecretEnvironmentError::DuplicateName { name });
            }
            bytes = bytes.saturating_add(name.len()).saturating_add(value.len());
            if environment.0.len() >= MAX_SECRET_ENV_ENTRIES || bytes > MAX_SECRET_ENV_BYTES {
                return Err(SecretEnvironmentError::TooLarge);
            }
            environment.0.insert(name, value);
        }
        Ok(environment)
    }

    /// Names safe for a public summary or audit record.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    /// Values for the private request and stdin-delivery path only.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }

    /// Whether this request supplies any explicit environment values.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Debug for SecretEnvironment {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecretEnvironment")
            .field("names", &self.names().collect::<Vec<_>>())
            .finish()
    }
}

impl Serialize for SecretEnvironment {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        Serialize::serialize(&self.0, serializer)
    }
}

impl<'de> Deserialize<'de> for SecretEnvironment {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct EnvironmentVisitor;
        impl<'de> Visitor<'de> for EnvironmentVisitor {
            type Value = SecretEnvironment;

            fn expecting(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object mapping environment names to private string values")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut assignments = Vec::new();
                let mut bytes = 0usize;
                while let Some((name, value)) = map.next_entry::<String, String>()? {
                    bytes = bytes.saturating_add(name.len()).saturating_add(value.len());
                    if assignments.len() >= MAX_SECRET_ENV_ENTRIES || bytes > MAX_SECRET_ENV_BYTES {
                        return Err(de::Error::custom(SecretEnvironmentError::TooLarge));
                    }
                    assignments.push((name, value));
                }
                SecretEnvironment::new(assignments).map_err(de::Error::custom)
            }
        }
        // Deserializers may include an unexpected scalar's complete value in
        // their default error text. Replace that text at this private boundary.
        deserializer.deserialize_map(EnvironmentVisitor).map_err(|_| {
            de::Error::custom(
                "invalid explicit environment: require unique portable names and NUL-free string values within the input limits",
            )
        })
    }
}

/// A refusal of explicit environment input; messages never contain values.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecretEnvironmentError {
    /// A name is not portable or uses the reserved shell-protocol prefix.
    #[error("an environment name is invalid or uses the reserved __sd_ prefix")]
    InvalidName,
    /// A value contains NUL, which an operating-system environment cannot carry.
    #[error("environment value for {name} contains NUL")]
    InvalidValue {
        /// The validated variable name, without its value.
        name: String,
    },
    /// One request assigns the same name more than once.
    #[error("environment name {name} occurs more than once")]
    DuplicateName {
        /// The validated variable name, without its value.
        name: String,
    },
    /// The entry count or combined name/value byte budget was exceeded.
    #[error("explicit environment exceeds 256 entries or 1048576 bytes")]
    TooLarge,
}
