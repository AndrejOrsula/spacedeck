//! Idempotency tokens: how a retried submit stays one submit.
//!
//! The case this exists for is narrow and unavoidable. A client launches a job,
//! the launch succeeds on the target, and the client dies — or the connection
//! drops — before it records the id. The operator, or more likely the agent,
//! retries. Without a token the retry launches a second copy of a job that is
//! already running, on a fleet where the first copy holds a GPU.
//!
//! Two details make the difference between a token that works and one that
//! looks like it does.
//!
//! **The token's home is derived from the token, never from placement.** If the
//! home were "the host the job landed on", a retry would re-run placement,
//! land somewhere else, find no token there, and launch exactly the duplicate
//! the mechanism exists to prevent. Hashing the token over the sorted inventory
//! makes the home a property of the token alone, so both attempts look in the
//! same place.
//!
//! **The claim is two `mkdir`s, not a `mkdir` and a write.** `mkdir` is atomic,
//! so the first one settles who won — but the winner then has to record *which
//! job* it launched, and a file write is not atomic with respect to a reader.
//! The record is therefore a uniquely-named child directory, and a loser that
//! finds the parent still empty retries with bounded backoff rather than
//! concluding anything.

use crate::inventory::Host;

/// A 64-bit FNV-1a hash of a token.
///
/// Hand-rolled rather than `DefaultHasher`, which is explicitly not stable
/// across Rust releases: a token's home host must be the same on a laptop, on
/// the drain client, and next year, or the mechanism silently stops working
/// after a toolchain upgrade. FNV-1a is four lines and fixed forever.
#[must_use]
pub fn hash(token: &str) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut acc = OFFSET;
    for byte in token.as_bytes() {
        acc ^= u64::from(*byte);
        acc = acc.wrapping_mul(PRIME);
    }
    acc
}

/// The hash, as the directory name a claim uses.
#[must_use]
pub fn digest(token: &str) -> String {
    format!("{:016x}", hash(token))
}

/// Which host holds a token's record.
///
/// The inventory is sorted by name first, so the answer does not depend on the
/// order the configuration file happened to list its hosts in — a reordered
/// file must not relocate every live token.
///
/// Returns `None` only for an empty fleet.
#[must_use]
pub fn home<'a>(token: &str, hosts: &'a [Host]) -> Option<&'a Host> {
    if hosts.is_empty() {
        return None;
    }
    let mut names: Vec<&Host> = hosts.iter().collect();
    names.sort_by(|a, b| a.name.cmp(&b.name));
    let index = usize::try_from(hash(token) % names.len() as u64).unwrap_or(0);
    names.get(index).copied()
}

/// The outcome of trying to claim a token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenClaim {
    /// This caller won; nothing had used the token before.
    Won,
    /// Someone already used it, and this is what they launched.
    Lost {
        /// The job or manifest id recorded by the winner.
        owner: String,
    },
    /// The token is claimed but the winner has not recorded its id yet.
    ///
    /// Distinct from `Lost` on purpose: the caller should retry rather than
    /// conclude anything, because the winner is milliseconds away from writing
    /// the record and reporting "already submitted, id unknown" is useless.
    Pending,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn host(name: &str) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
        }
    }

    #[test]
    fn the_hash_is_fixed_rather_than_whatever_the_toolchain_provides() {
        // Pinned values. If these change, every live token relocates and the
        // mechanism silently stops preventing duplicates.
        assert_eq!(hash(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(hash("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(digest("sweep-2026-08-21").len(), 16);
    }

    #[test]
    fn a_token_lands_on_the_same_host_however_the_inventory_is_ordered() {
        // The retry that this mechanism exists for often runs on a different
        // machine, whose configuration file may list the same hosts in a
        // different order.
        let forward = vec![host("a"), host("b"), host("c"), host("d")];
        let backward = vec![host("d"), host("c"), host("b"), host("a")];
        for token in ["one", "two", "three", "a-longer-token-value"] {
            assert_eq!(
                home(token, &forward).unwrap().name,
                home(token, &backward).unwrap().name,
                "{token}"
            );
        }
    }

    #[test]
    fn different_tokens_spread_over_the_fleet() {
        // Not a uniformity guarantee, just a check that the hash is doing
        // something: all tokens landing on one host would work but would make
        // that host a single point of failure for every submit.
        let hosts: Vec<Host> = ["a", "b", "c", "d", "e", "f", "g", "h"]
            .into_iter()
            .map(host)
            .collect();
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..64 {
            seen.insert(home(&format!("token-{i}"), &hosts).unwrap().name.clone());
        }
        assert!(seen.len() > 1, "every token landed on {seen:?}");
    }

    #[test]
    fn an_empty_fleet_has_no_home() {
        assert!(home("x", &[]).is_none());
    }

    #[test]
    fn one_host_is_always_the_home() {
        let hosts = vec![host("only")];
        assert_eq!(home("anything", &hosts).unwrap().name, "only");
    }
}
