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
/// **Rendezvous hashing**, not `hash(token) % len`. The difference is the whole
/// point of this function, and the first version got it wrong in a way that
/// quietly disarmed the mechanism.
///
/// A token's home has to stay put, because that is the only place a retry knows
/// to look: the architecture says as much — derive it from placement and "a retry re-runs
/// placement, lands on a different host, finds no token, and launches the
/// duplicate the mechanism exists to prevent". Deriving it from the token and
/// then indexing modulo the fleet size has exactly that failure with an extra
/// step. Adding one host to the inventory changes `len`, which moves *almost
/// every* token: the retry asks a host that has never heard of it, is told it
/// won, and launches the duplicate. The design records the unreachable-home
/// case and not this one.
///
/// Rendezvous hashing scores every host for the token and takes the highest.
/// Adding a host moves only the tokens that host now scores highest for —
/// roughly one in N rather than nearly all — and removing one moves only the
/// tokens it held, which is the case the fleet sweep already covers because
/// that host is gone.
///
/// The name breaks a tie, so the answer never depends on the order the
/// configuration file happened to list its hosts in.
///
/// Returns `None` only for an empty fleet.
#[must_use]
pub fn home<'a>(token: &str, hosts: &'a [Host]) -> Option<&'a Host> {
    hosts.iter().max_by(|a, b| {
        score(token, &a.name)
            .cmp(&score(token, &b.name))
            // Highest score wins; the name breaks a tie so two hosts that
            // collide still resolve the same way on every client.
            .then_with(|| a.name.cmp(&b.name))
    })
}

/// One host's rendezvous score for a token.
///
/// The token and the host name are hashed *together*, which is what makes the
/// score independent of how many other hosts exist.
///
/// The FNV output is then run through a finalising mix, and that is not
/// decoration. FNV-1a folds bytes in sequence, so two host names sharing a
/// prefix — `h1` and `h11`, `queue1` and `queue10`, which is what a real
/// inventory looks like — produce correlated hashes, and correlated scores
/// break the property this function exists for. Measured before the mix:
/// adding one host to a fleet of ten moved a quarter of all tokens, where
/// rendezvous hashing should move one in eleven. After: one in eleven.
fn score(token: &str, host: &str) -> u64 {
    mix(hash(&format!("{token}\u{1f}{host}")))
}

/// `SplitMix64`'s finalising mix: avalanche for a hash that has little of its own.
///
/// Kept separate from [`hash`], whose exact output is pinned by a test and used
/// as a directory name on every target — changing that would orphan every live
/// token record, which is a migration rather than a bug fix.
fn mix(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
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
            mac: None,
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
    fn adding_a_host_moves_almost_no_tokens() {
        // The property the whole function exists for. A token's home is the
        // only place a retry knows to look, so a home that moves when the
        // inventory changes hands the retry a host that has never heard of the
        // token — which answers "won", and the duplicate launches.
        //
        // `hash(token) % len` moves nearly every token when `len` changes by
        // one. Rendezvous hashing moves only those the new host now scores
        // highest for.
        let before: Vec<Host> = (1..=10).map(|i| host(&format!("h{i}"))).collect();
        let mut after = before.clone();
        after.push(host("h11"));

        let tokens: Vec<String> = (0..400).map(|i| format!("token-{i}")).collect();
        let moved = tokens
            .iter()
            .filter(|t| home(t, &before).map(|h| &h.name) != home(t, &after).map(|h| &h.name))
            .count();

        // One in eleven is the expectation; the bound is loose enough not to be
        // flaky and tight enough that `% len` — which moves roughly nine in ten
        // — could never pass it.
        assert!(
            moved < tokens.len() / 4,
            "{moved} of {} tokens changed home when one host was added",
            tokens.len()
        );

        // And every token that did *not* move must still resolve to a host that
        // exists, which is what makes the survivors safe rather than merely
        // unchanged.
        for token in &tokens {
            assert!(home(token, &after).is_some());
        }
    }

    #[test]
    fn removing_a_host_moves_only_what_it_held() {
        // The other direction, and the one the fleet sweep already covers: a
        // token homed on a host that is gone has to move, and nothing else
        // should.
        let before: Vec<Host> = (1..=8).map(|i| host(&format!("h{i}"))).collect();
        let after: Vec<Host> = before.iter().filter(|h| h.name != "h3").cloned().collect();

        for i in 0..300 {
            let token = format!("t-{i}");
            let was = home(&token, &before).map(|h| h.name.clone());
            let now = home(&token, &after).map(|h| h.name.clone());
            if was.as_deref() != Some("h3") {
                assert_eq!(was, now, "token {token} moved although its home remained");
            }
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
