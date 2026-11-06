//! Read-only state-root consistency checks for inventory aliases.
//!
//! The same measured machine may have more than one inventory name. Each name
//! must derive the same host-scoped root before a caller treats those aliases
//! as one target. This module only derives and compares values; it never
//! probes, creates, or modifies state.

use std::collections::BTreeMap;

use crate::capability::{Capabilities, HostCapabilities};
use crate::inventory::Host;
use crate::job::StateRoot;

/// The measured root shared by one machine identity and its aliases.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AliasRootGroup {
    /// The target's measured machine identity.
    pub machine_id: String,
    /// The root derived from the host's configured base and measured home.
    pub state_root: StateRoot,
    /// Inventory aliases that produced this identity and root.
    pub hosts: Vec<String>,
}

/// A read-only alias-root consistency failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AliasRootError {
    /// A successful capability answer did not contain a stable machine id.
    #[error("host {host:?} has no measured machine id; its state root cannot be compared")]
    MissingMachineId {
        /// Inventory alias with the incomplete answer.
        host: String,
    },
    /// Aliases measured the same machine but derived different roots.
    #[error(
        "machine {machine_id:?} has aliases {hosts:?} with differing derived state roots {roots:?}"
    )]
    ConflictingRoots {
        /// Shared measured machine identity.
        machine_id: String,
        /// Aliases in the conflicting group.
        hosts: Vec<String>,
        /// Distinct derived roots observed for that group.
        roots: Vec<String>,
    },
}

/// Derives a target state root using the same rule as the job context.
///
/// # Errors
///
/// Returns [`AliasRootError::MissingMachineId`] when the capability answer
/// cannot safely select a machine-scoped root.
pub fn state_root_for(
    host: &Host,
    capabilities: &Capabilities,
) -> Result<StateRoot, AliasRootError> {
    let machine_id = capabilities
        .machine_id
        .as_deref()
        .filter(|machine_id| !machine_id.trim().is_empty())
        .ok_or_else(|| AliasRootError::MissingMachineId {
            host: host.name.clone(),
        })?;
    Ok(match &host.state_root {
        Some(base) => StateRoot::under(base, machine_id),
        None => StateRoot::new(&capabilities.home, machine_id),
    })
}

/// Groups successful capability facts by measured machine id and refuses
/// aliases that derive different roots for one machine.
///
/// The iterator contains only successful capability facts. This keeps an
/// unanswered host out of the comparison: consistency is unknown until that
/// host is measured. A successful answer without a machine id is an explicit
/// typed refusal because it cannot safely select a state root.
///
/// # Errors
///
/// Returns [`AliasRootError::MissingMachineId`] or
/// [`AliasRootError::ConflictingRoots`] without touching the filesystem.
pub fn validate_alias_roots<'a, I>(
    facts: I,
) -> Result<BTreeMap<String, AliasRootGroup>, AliasRootError>
where
    I: IntoIterator<Item = (&'a Host, &'a Capabilities)>,
{
    let mut groups: BTreeMap<String, AliasRootGroup> = BTreeMap::new();
    for (host, capabilities) in facts {
        let machine_id = capabilities
            .machine_id
            .as_deref()
            .filter(|machine_id| !machine_id.trim().is_empty())
            .ok_or_else(|| AliasRootError::MissingMachineId {
                host: host.name.clone(),
            })?;
        let root = state_root_for(host, capabilities)?;
        if let Some(group) = groups.get_mut(machine_id) {
            if group.state_root != root {
                let mut roots = vec![group.state_root.path().to_owned(), root.path().to_owned()];
                roots.sort();
                roots.dedup();
                let mut hosts = group.hosts.clone();
                hosts.push(host.name.clone());
                hosts.sort();
                hosts.dedup();
                return Err(AliasRootError::ConflictingRoots {
                    machine_id: machine_id.to_owned(),
                    hosts,
                    roots,
                });
            }
            group.hosts.push(host.name.clone());
        } else {
            groups.insert(
                machine_id.to_owned(),
                AliasRootGroup {
                    machine_id: machine_id.to_owned(),
                    state_root: root,
                    hosts: vec![host.name.clone()],
                },
            );
        }
    }
    Ok(groups)
}

/// Runs [`validate_alias_roots`] over the successful answers in a probe
/// report. Unanswered hosts remain outside the comparison, so the caller can
/// report consistency as unknown while preserving this helper's read-only
/// behavior.
///
/// # Errors
///
/// Returns [`AliasRootError`] when a successful probe lacks a machine identity
/// or aliases of one machine derive conflicting roots.
pub fn validate_measured_alias_roots<'a, I>(
    facts: I,
) -> Result<BTreeMap<String, AliasRootGroup>, AliasRootError>
where
    I: IntoIterator<Item = (&'a Host, &'a HostCapabilities)>,
{
    validate_alias_roots(facts.into_iter().filter_map(|(host, result)| {
        result
            .capabilities
            .as_ref()
            .map(|capabilities| (host, capabilities))
    }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn host(name: &str, state_root: Option<&str>) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            peer_addr: None,
            local: false,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            strict_runner: false,
            path: None,
            state_root: state_root.map(str::to_owned),
            mac: None,
            reserve: None,
            window: None,
            identity: None,
        }
    }

    fn capabilities(machine_id: &str, home: &str) -> Capabilities {
        Capabilities {
            machine_id: Some(machine_id.to_owned()),
            home: home.to_owned(),
            ..Capabilities::default()
        }
    }

    #[test]
    fn aliases_with_one_measured_machine_share_one_derived_root() {
        let first = host("alias-a", None);
        let second = host("alias-b", None);
        let first_caps = capabilities("machine-a", "/home/user");
        let second_caps = capabilities("machine-a", "/home/user");

        let groups =
            validate_alias_roots([(&first, &first_caps), (&second, &second_caps)]).unwrap();
        let group = groups.get("machine-a").unwrap();
        assert_eq!(group.state_root, StateRoot::new("/home/user", "machine-a"));
        assert_eq!(group.hosts, ["alias-a", "alias-b"]);
    }

    #[test]
    fn aliases_with_different_configured_bases_refuse() {
        let first = host("alias-a", Some("/scratch/a"));
        let second = host("alias-b", Some("/scratch/b"));
        let caps = capabilities("machine-a", "/home/user");

        let error = validate_alias_roots([(&first, &caps), (&second, &caps)]).unwrap_err();
        assert!(matches!(error, AliasRootError::ConflictingRoots { .. }));
    }

    #[test]
    fn an_unanswered_probe_is_ignored_but_missing_machine_id_refuses() {
        let host = host("alias-a", None);
        let result = HostCapabilities {
            host: host.name.clone(),
            capabilities: None,
            jobs: None,
            warnings: Vec::new(),
            error: Some("unreachable".to_owned()),
        };
        assert!(
            validate_measured_alias_roots([(&host, &result)])
                .unwrap()
                .is_empty()
        );

        let caps = capabilities("", "/home/user");
        let error = validate_alias_roots([(&host, &caps)]).unwrap_err();
        assert!(matches!(error, AliasRootError::MissingMachineId { .. }));
    }
}
