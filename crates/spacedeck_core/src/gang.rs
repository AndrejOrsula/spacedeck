//! Gang jobs: co-scheduled worker sets with a rendezvous.
//!
//! A gang is N jobs that are only useful together. Admission is therefore
//! all-or-nothing — quorum, in Volcano's `minAvailable` sense — and each worker
//! is told, at placement time, who the others are. That is the whole feature:
//! spacedeck is the one party that knows the full set, so it computes the
//! rendezvous facts and hands them over as environment variables.
//!
//! # The hard line
//!
//! No barrier service, no health-check RPC into the application, no relay of
//! payload traffic. Rendezvous is environment variables computed once and
//! ordinary job lifecycle afterwards. spacedeck's involvement ends when the
//! first application socket opens, and everything this module promises is
//! bounded by that.
//!
//! # Three things that are easy to get wrong
//!
//! **Quorum counts ranks; slots are a separate test.** Per-rank overrides let a
//! coordinator cost zero slots, so a five-rank quorum may need only four slots.
//! The naive reading — "find slots for at least `min_workers`" — is satisfied by
//! four runners and no coordinator, which is not the gang anybody asked for.
//!
//! **The admitted subset is chosen, not truncated.** Once `[rank."5.."]` can
//! mean "evaluators", ranks stop being fungible, and taking the first `n` and
//! dropping the tail silently changes what runs.
//!
//! **A peer address is not a connect address.** The inventory's `addr`
//! says how *this client* reaches a host and may be an ssh alias resolved
//! through a bastion. Workers need something routable *between targets*. Getting
//! this wrong does not fail: the gang launches and hangs at rendezvous forever,
//! and the design guarantees spacedeck cannot see why. So admission refuses instead.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::inventory::{Host, Limits};
use crate::manifest::{JobPreview, JobSpec, Manifest, ManifestError, ManifestKind};
use crate::{manifest, sync};
use std::cmp::Reverse;
use std::fmt::{Display, Formatter};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::{cmp, fmt};

/// Maximum number of search states explored by the default admission API.
///
/// Admission is deliberately bounded: a malformed or unusually large gang
/// must not make a command line client spend an unbounded amount of time
/// enumerating placements. Callers that need a smaller deterministic budget
/// for a plan preview can use [`GangPlan::admit_with_limits_and_budget`].
pub const DEFAULT_ADMISSION_SEARCH_BUDGET: usize = 100_000;

/// The default port rank 0 binds and every peer dials.
pub const DEFAULT_COORD_PORT: u16 = 5555;

/// How ranks are spread over hosts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Placement {
    /// One rank per host where possible — the actor-learner and test-lane shape.
    #[default]
    Spread,
    /// Fill each host before moving on — the co-located shape.
    Pack,
}

impl Placement {
    /// Parses the manifest's spelling.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "spread" => Some(Self::Spread),
            "pack" => Some(Self::Pack),
            _ => None,
        }
    }
}

/// What to do when one worker exits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnWorkerExit {
    /// Any worker's death group-kills the gang and marks it failed.
    #[default]
    Kill,
    /// Emit an event and leave the survivors running.
    Notify,
    /// Do nothing.
    Ignore,
}

impl OnWorkerExit {
    /// Parses the manifest's spelling.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "kill" => Some(Self::Kill),
            "notify" => Some(Self::Notify),
            "ignore" => Some(Self::Ignore),
            _ => None,
        }
    }
}

/// A rank's part in the gang.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Rank 0.
    Coordinator,
    /// Every other rank.
    Worker,
}

impl Display for Role {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Coordinator => "coordinator",
            Self::Worker => "worker",
        })
    }
}

/// Errors from gang planning.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GangError {
    /// The manifest is not a gang.
    #[error("manifest {name:?} is kind = \"matrix\"; gang planning needs kind = \"gang\"")]
    NotAGang {
        /// The manifest name.
        name: String,
    },
    /// `workers` was absent or zero.
    #[error("gang {name:?} declares no workers")]
    NoWorkers {
        /// The manifest name.
        name: String,
    },
    /// `min_workers` exceeds `workers`.
    #[error("gang {name:?} wants a quorum of {min_workers} from only {workers} worker(s)")]
    QuorumTooLarge {
        /// The manifest name.
        name: String,
        /// The declared quorum.
        min_workers: u32,
        /// The declared size.
        workers: u32,
    },
    /// A `[rank.*]` key is not a rank or a rank range.
    #[error("gang {name:?} has a rank block keyed {key:?}, which is not a rank, `N..`, or `N..M`")]
    BadRankKey {
        /// The manifest name.
        name: String,
        /// The offending key.
        key: String,
    },
    /// An enumerated value was not one of the accepted spellings.
    #[error("gang {name:?}: {key} = {value:?} is not one of {accepted}")]
    BadValue {
        /// The manifest name.
        name: String,
        /// Which key.
        key: &'static str,
        /// What it said.
        value: String,
        /// What would have worked.
        accepted: &'static str,
    },
}

/// Why admission could not place a gang.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AdmissionFailure {
    /// Fewer ranks could be placed than the quorum requires.
    ///
    /// The gang waits whole rather than launching partially: a fragment sits
    /// forever on a `world_size` that will never arrive.
    #[error(
        "only {admitted} of {needed} rank(s) could be placed; the gang waits rather than launching partially"
    )]
    BelowQuorum {
        /// How many were placeable.
        admitted: usize,
        /// How many were needed.
        needed: usize,
    },
    /// An admitted host has no address other targets could use.
    ///
    /// Refused rather than attempted, because the alternative is a gang that
    /// launches and hangs at rendezvous with no spacedeck-visible cause.
    #[error(
        "host {host} has no usable peer address (client addr {addr:?}); set peer_addr to an IP address or DNS hostname without a port"
    )]
    NoPeerAddress {
        /// The host.
        host: String,
        /// Its client-facing address.
        addr: String,
    },
    /// A rank's hard placement constraint could not be met.
    ///
    /// Hard on purpose: a `[rank.0] on = "edge"` that degrades to "anywhere"
    /// strands the coordinator on a Queue while the big GPU idles.
    #[error(
        "rank {rank} requires {constraint}, which no host with room satisfies; the gang waits rather than misplacing it"
    )]
    RankUnplaceable {
        /// The rank.
        rank: u32,
        /// What it asked for.
        constraint: String,
    },
    /// Rank 0 could not be placed, so there is nothing for the others to
    /// rendezvous with.
    ///
    /// Quorum counts ranks, and a coordinator is one rank among them — so a
    /// gang whose workers all fit and whose coordinator does not passed the
    /// quorum test and launched. Every survivor was then told to dial
    /// `{coord}`, which resolved to the lowest *admitted* rank: another worker,
    /// running worker code, listening on nothing. The rendezvous contract is
    /// written in terms of rank 0, so its absence is not a smaller gang
    /// but a broken one.
    ///
    /// The way in is the ordinary shape rather than an exotic one: the
    /// coordinator usually holds the model, so it is the largest rank and the
    /// first to fail to find room.
    #[error(
        "rank 0 could not be placed ({reason}), and every other rank is told to rendezvous with it; the gang waits rather than launching without a coordinator"
    )]
    NoCoordinator {
        /// Why no host suited it.
        reason: String,
    },
    /// A worker's listening port would fall outside the port range.
    ///
    /// `worker_port_base + local_rank` is computed in `u32`, so it does not
    /// overflow — it silently produces a number no socket can bind and no peer
    /// can dial, and `pack` is the placement that makes it reachable by putting
    /// many ranks on one host. Refused at admission, where the number of ranks
    /// per host is finally known, rather than shipped into a peer list as
    /// `192.0.2.8:65600`.
    #[error(
        "worker_port_base = {base} plus {ranks} rank(s) on {host} reaches port {port}, which is past 65535; lower worker_port_base or spread the gang"
    )]
    WorkerPortOutOfRange {
        /// The configured base.
        base: u16,
        /// How many ranks that host carries.
        ranks: u32,
        /// The host.
        host: String,
        /// The port that would have been handed out.
        port: u32,
    },
    /// A configured blast-radius or concurrency limit cannot carry the
    /// requested gang.
    #[error(
        "gang requests {requested} rank(s), but {limit} permits at most {allowed}; lower workers or raise the configured limit"
    )]
    LimitExceeded {
        /// The name of the limit that won the cap calculation.
        limit: &'static str,
        /// The requested rank or host count.
        requested: usize,
        /// The configured limit.
        allowed: usize,
    },
    /// The bounded placement search could not establish a result before its
    /// work budget ran out.
    #[error(
        "gang admission search exhausted after {explored} state(s) (budget {budget}); retry with a larger search budget"
    )]
    SearchExhausted {
        /// Number of states visited before stopping.
        explored: usize,
        /// Maximum number of states allowed.
        budget: usize,
    },
}

/// One rank's requirements, after merging the base `[job]` with its overrides.
#[derive(Debug, Clone, PartialEq)]
pub struct RankRequirement {
    /// Zero-based rank. Rank 0 is the coordinator.
    pub rank: u32,
    /// Slots this rank occupies. Zero is a CPU tenant.
    pub slots: u32,
    /// Tags the host must carry.
    pub require: Vec<String>,
    /// A hard host-set constraint, when the rank block set one.
    pub on: Option<String>,
    /// Coordinator or worker.
    pub role: Role,
    /// The rank's own job specification.
    pub job: JobSpec,
}

/// A gang, parsed and merged but not yet placed.
#[derive(Debug, Clone, PartialEq)]
pub struct GangPlan {
    /// The manifest's name.
    pub name: String,
    /// How many ranks were asked for.
    pub workers: u32,
    /// How many must be placeable for the gang to launch.
    pub min_workers: u32,
    /// Optional manifest cap on simultaneously admitted ranks.
    ///
    /// A gang cannot serialize its ranks: every admitted rank is launched as
    /// one co-scheduled worker. This cap may lower the configured running cap,
    /// and a declared quorum may allow the resulting smaller world size.
    pub max_parallel: Option<usize>,
    /// Spread or pack.
    pub placement: Placement,
    /// The one port rank 0 binds.
    pub coord_port: u16,
    /// Base for per-worker listening ports, when set.
    pub worker_port_base: Option<u16>,
    /// What a worker's death does.
    pub on_worker_exit: OnWorkerExit,
    /// Every rank, in order.
    pub ranks: Vec<RankRequirement>,
    /// The manifest's own host-set expression, which a rank without an `on`
    /// is admitted against.
    pub on: String,
}

/// One placed rank.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    /// The rank.
    pub rank: u32,
    /// Inventory name of the host it landed on.
    pub host: String,
    /// Index among the ranks on *that* host, zero-based.
    pub local_rank: u32,
    /// Slots it holds.
    pub slots: u32,
}

/// A gang that has been placed and may be launched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    /// Where each admitted rank goes.
    pub assignments: Vec<Assignment>,
    /// The admitted count, which is what `world_size` means.
    ///
    /// When a gang is admitted below full strength the rendezvous facts reflect
    /// what was *actually* placed, because they are placement-time truths. The
    /// missing workers are not topped up later; mid-run membership change is
    /// elasticity, which is a separate question.
    pub world_size: u32,
    /// The coordinator's peer address.
    pub coord_addr: String,
    /// The port every peer dials.
    pub coord_port: u16,
    /// Every rank's `peer_addr:port`, in rank order.
    ///
    /// The port is each rank's own listening port when `worker_port_base` is
    /// set, and the coordinator's otherwise. Under `pack` several ranks share a
    /// host, so without per-rank ports the list is the same address repeated —
    /// syntactically a peer list and practically useless.
    pub peers: Vec<String>,
}

impl Admission {
    /// The rendezvous variables for one admitted rank.
    ///
    /// The environment set and the template set are deliberately symmetric:
    /// every `SPACEDECK_*` variable has a `{twin}`, so nothing is reachable one
    /// way only. No framework-specific names are set — a torch user writes
    /// `MASTER_ADDR = "{coord_addr}"` themselves, which is dstack and Slurm
    /// practice and leaves no collision to manage.
    #[must_use]
    pub fn rendezvous(
        &self,
        gang_id: &str,
        rank: u32,
        worker_port_base: Option<u16>,
    ) -> BTreeMap<String, String> {
        let mut vars = BTreeMap::new();
        let Some(assignment) = self.assignments.iter().find(|a| a.rank == rank) else {
            return vars;
        };
        let role = if rank == 0 {
            Role::Coordinator
        } else {
            Role::Worker
        };
        vars.insert("gang_id".to_owned(), gang_id.to_owned());
        vars.insert("rank".to_owned(), rank.to_string());
        vars.insert("local_rank".to_owned(), assignment.local_rank.to_string());
        vars.insert("world_size".to_owned(), self.world_size.to_string());
        vars.insert(
            "coord".to_owned(),
            endpoint(&self.coord_addr, self.coord_port),
        );
        vars.insert("coord_addr".to_owned(), self.coord_addr.clone());
        vars.insert("coord_port".to_owned(), self.coord_port.to_string());
        vars.insert("peers".to_owned(), self.peers.join(","));
        vars.insert("role".to_owned(), role.to_string());
        if let Some(base) = worker_port_base {
            // A separate concern from rendezvous: `pack` can put several ranks
            // on one host, and each needs its own listening port. The
            // coordinator's port is never offset — every peer dials the same
            // one, so a per-rank value would give each worker a different
            // rendezvous target and nothing would ever connect.
            let port = u32::from(base) + assignment.local_rank;
            vars.insert("bind_port".to_owned(), port.to_string());
        }
        vars
    }

    /// The variable naming rank 0's mpirun hostfile.
    ///
    /// A `const` rather than a literal at the one place it is used, because the
    /// generated environment reference is built from the `const`s that name the
    /// variables spacedeck *sets* — a name that exists only inside a `format!`
    /// or an `insert` cannot be documented by a generator that reads the code.
    pub const HOSTFILE_ENV: &'static str = "SPACEDECK_HOSTFILE";

    /// The `SPACEDECK_*` environment for one rank.
    #[must_use]
    pub fn environment(
        &self,
        gang_id: &str,
        rank: u32,
        worker_port_base: Option<u16>,
        hostfile_path: Option<&str>,
    ) -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        for (key, value) in self.rendezvous(gang_id, rank, worker_port_base) {
            env.insert(format!("SPACEDECK_{}", key.to_uppercase()), value);
        }
        // Only rank 0 gets the hostfile: it is the process that would run
        // `mpirun`, and handing every worker a path to a file only one of them
        // has is an invitation to a confusing failure.
        if rank == 0
            && let Some(path) = hostfile_path
        {
            env.insert(Self::HOSTFILE_ENV.to_owned(), path.to_owned());
        }
        env
    }

    /// An mpirun-ready hostfile.
    ///
    /// `slots=` here is MPI's process count for that host, not spacedeck's
    /// capacity meaning — the same word for two different things, which is
    /// worth knowing before reading the file.
    ///
    /// This works only if target-to-target SSH authentication exists, which
    /// spacedeck's client-centric model never establishes. That prerequisite is
    /// the user's to arrange. Ranks that `mpirun` itself spawns are not
    /// spacedeck jobs: they are invisible to slot accounting, to `jobs`, to
    /// `on_worker_exit` and to `cancel`.
    /// Peer addresses, not inventory names. `mpirun` reads this file *on the
    /// target* and dials each host from there, so a name that only means
    /// something to the client — an `~/.ssh/config` alias, which `addr` is
    /// allowed to be — sends it somewhere that does not resolve. That is the
    /// exact failure this check prevents, and this was the one artifact
    /// that left the client carrying the wrong kind of address.
    ///
    /// Rank order, not alphabetical: `mpirun` maps processes to hosts in file
    /// order, so rank 0's host has to come first or the coordinator is not
    /// where the hostfile says it is.
    #[must_use]
    pub fn hostfile(&self) -> String {
        let mut order: Vec<&str> = Vec::new();
        let mut counts: BTreeMap<&str, u32> = BTreeMap::new();
        for peer in &self.peers {
            let addr = endpoint_address(peer);
            if !counts.contains_key(addr) {
                order.push(addr);
            }
            *counts.entry(addr).or_default() += 1;
        }
        let mut out = String::new();
        for addr in order {
            let count = counts.get(addr).copied().unwrap_or(0);
            let _ = writeln!(out, "{addr} slots={count}");
        }
        out
    }
}

/// Formats an address and port without making an IPv6 endpoint ambiguous.
///
/// `coord_addr` and `peer_addr` are stored as host addresses, without a port.
/// Brackets are accepted on input as a convenience and normalized to exactly
/// one pair in the resulting endpoint.
fn endpoint(addr: &str, port: u16) -> String {
    endpoint_u32(addr, u32::from(port))
}

fn endpoint_u32(addr: &str, port: u32) -> String {
    format!("{}:{port}", sync::bracket_ipv6(addr))
}

/// Extracts the host address from an endpoint produced by [`endpoint`].
///
/// The fallback keeps old, unbracketed IPv4 endpoints readable and leaves an
/// unbracketed IPv6 value intact rather than dropping its final hextet.
fn endpoint_address(value: &str) -> &str {
    if let Some(value) = value.strip_prefix('[')
        && let Some((address, _port)) = value.split_once("]:")
    {
        return address;
    }
    if let Some((address, port)) = value.rsplit_once(':')
        && port.parse::<u16>().is_ok()
        && !address.contains(':')
    {
        return address;
    }
    value
}

/// Whether a host has an address other *targets* can use.
///
/// An explicit valid `peer_addr` always wins; an invalid explicit value is
/// refused. Failing that, an `addr` that is an IP
/// literal or a dotted name is taken as fleet-resolvable. A bare label like
/// `edge` is refused, because it is exactly as likely to be an `~/.ssh/config`
/// alias — which means nothing on another machine — as it is to be a resolvable
/// hostname, and the failure mode of guessing wrong is a silent hang.
///
/// A local inventory host is different: its `addr` is retained only for SSH
/// compatibility and may be a placeholder. It can participate in a gang only
/// with an explicit, valid `peer_addr`.
#[must_use]
pub fn peer_address(host: &Host) -> Option<String> {
    if let Some(peer) = &host.peer_addr {
        return valid_peer_address(peer).then(|| peer.clone());
    }
    if host.local {
        return None;
    }
    let addr = host.addr.trim();
    let looks_routable = addr.contains('.') || addr.contains(':');
    if looks_routable && valid_peer_address(addr) {
        Some(addr.to_owned())
    } else {
        None
    }
}

/// Validates a bounded host address, without DNS lookup or port interpretation.
fn valid_peer_address(value: &str) -> bool {
    if value.is_empty() || value.len() > 255 {
        return false;
    }
    let bracketed = value.starts_with('[');
    let address = if bracketed {
        let Some(address) = value.strip_prefix('[').and_then(|s| s.strip_suffix(']')) else {
            return false;
        };
        address
    } else {
        value
    };
    if let Some((ip, zone)) = address.split_once('%') {
        return valid_scoped_ipv6(ip, zone);
    }
    if address.parse::<Ipv6Addr>().is_ok() {
        return true;
    }
    if bracketed {
        return false;
    }
    if address.parse::<Ipv4Addr>().is_ok() {
        return true;
    }
    valid_dns_name(address)
}

/// Whether `ip%zone` is an IPv6 literal with a nonempty, plain zone id.
fn valid_scoped_ipv6(ip: &str, zone: &str) -> bool {
    ip.parse::<Ipv6Addr>().is_ok()
        && !zone.is_empty()
        && zone
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
}

/// Whether `address` is a bounded DNS name that cannot be read as a number.
fn valid_dns_name(address: &str) -> bool {
    let name = address.strip_suffix('.').unwrap_or(address);
    if name.len() > 253
        || name
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return false;
    }
    name.split('.').all(valid_dns_label)
}

/// Whether one DNS label is 1 to 63 alphanumerics or inner hyphens.
fn valid_dns_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && label
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && label
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
        && label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// The manifest's `placement`, defaulting to spread.
fn gang_placement(manifest: &Manifest, name: &str) -> Result<Placement, GangError> {
    match &manifest.manifest.placement {
        Some(text) => Placement::parse(text).ok_or_else(|| GangError::BadValue {
            name: name.to_owned(),
            key: "placement",
            value: text.clone(),
            accepted: "\"spread\" or \"pack\"",
        }),
        None => Ok(Placement::default()),
    }
}

/// The manifest's `on_worker_exit` policy, with its default.
fn gang_on_worker_exit(manifest: &Manifest, name: &str) -> Result<OnWorkerExit, GangError> {
    match &manifest.manifest.on_worker_exit {
        Some(text) => OnWorkerExit::parse(text).ok_or_else(|| GangError::BadValue {
            name: name.to_owned(),
            key: "on_worker_exit",
            value: text.clone(),
            accepted: "\"kill\", \"notify\" or \"ignore\"",
        }),
        None => Ok(OnWorkerExit::default()),
    }
}

/// The `[rank.*]` blocks, narrowest first.
fn rank_overrides(
    manifest: &Manifest,
    name: &str,
) -> Result<Vec<(RankMatcher, JobSpec)>, GangError> {
    let mut overrides = Vec::new();
    for (key, spec) in &manifest.rank {
        let matcher = RankMatcher::parse(key).ok_or_else(|| GangError::BadRankKey {
            name: name.to_owned(),
            key: key.clone(),
        })?;
        overrides.push((matcher, spec.clone()));
    }
    // Narrower blocks win, so `[rank.0]` beats `[rank."0.."]` however the
    // file ordered them.
    overrides.sort_by_key(|(matcher, _)| Reverse(matcher.width()));
    Ok(overrides)
}

/// Every rank's merged job and requirements.
fn rank_requirements(
    manifest: &Manifest,
    workers: u32,
    overrides: &[(RankMatcher, JobSpec)],
) -> Vec<RankRequirement> {
    (0..workers)
        .map(|rank| {
            let mut job = manifest.job.clone();
            for (matcher, spec) in overrides {
                if matcher.matches(rank) {
                    job = merge(&job, spec);
                }
            }
            RankRequirement {
                rank,
                slots: job.slots_per_job.unwrap_or(manifest.manifest.slots_per_job),
                require: job
                    .require
                    .clone()
                    .unwrap_or_else(|| manifest.manifest.require.clone()),
                on: job.on.clone(),
                role: if rank == 0 {
                    Role::Coordinator
                } else {
                    Role::Worker
                },
                job,
            }
        })
        .collect()
}

impl GangPlan {
    /// Builds a gang plan from a manifest.
    ///
    /// # Errors
    ///
    /// Any [`GangError`].
    pub fn from_manifest(manifest: &Manifest) -> Result<Self, GangError> {
        let name = manifest.manifest.name.clone();
        if manifest.manifest.kind != ManifestKind::Gang {
            return Err(GangError::NotAGang { name });
        }
        let workers = manifest.manifest.workers.unwrap_or(0);
        if workers == 0 {
            return Err(GangError::NoWorkers { name });
        }
        let min_workers = manifest.manifest.min_workers.unwrap_or(workers);
        if min_workers > workers {
            return Err(GangError::QuorumTooLarge {
                name,
                min_workers,
                workers,
            });
        }

        let placement = gang_placement(manifest, &name)?;
        let on_worker_exit = gang_on_worker_exit(manifest, &name)?;
        let overrides = rank_overrides(manifest, &name)?;
        let ranks = rank_requirements(manifest, workers, &overrides);

        Ok(Self {
            name,
            workers,
            min_workers,
            max_parallel: manifest.manifest.max_parallel,
            placement,
            coord_port: manifest.manifest.coord_port.unwrap_or(DEFAULT_COORD_PORT),
            worker_port_base: manifest.manifest.worker_port_base,
            on_worker_exit,
            ranks,
            on: manifest.manifest.on.clone(),
        })
    }

    /// Builds command-only previews for every merged rank without admission.
    ///
    /// Rank and role are known from the plan. Job identity, host and all
    /// rendezvous values remain symbolic because they are supplied only when
    /// a gang is minted and admitted. No inventory or target query is needed.
    ///
    /// # Errors
    ///
    /// Returns [`crate::manifest::ManifestError`] when a merged rank has no
    /// command or contains an invalid template.
    pub fn command_previews(&self) -> Result<Vec<JobPreview>, ManifestError> {
        self.ranks
            .iter()
            .enumerate()
            .map(|(index, rank)| {
                let mut vars = BTreeMap::new();
                for name in manifest::BUILTIN_VARS {
                    if *name != "tag" {
                        vars.insert((*name).to_owned(), format!("{{{name}}}"));
                    }
                }
                for name in manifest::GANG_VARS {
                    vars.insert((*name).to_owned(), format!("{{{name}}}"));
                }
                vars.insert("rank".to_owned(), rank.rank.to_string());
                vars.insert("role".to_owned(), rank.role.to_string());

                let command = manifest::render_command_preview(&rank.job, &self.name, vars)?;
                Ok(JobPreview {
                    index,
                    axes: BTreeMap::new(),
                    slots: rank.slots,
                    require: rank.require.clone(),
                    rank: Some(rank.rank),
                    command,
                    brace_escapes: manifest::command_uses_brace_escapes(rank.job.command.as_ref()),
                })
            })
            .collect()
    }

    /// Places the gang, or explains why it cannot be placed.
    ///
    /// `candidates` are hosts with the slots each currently has free, in the
    /// order the `on` expression produced — which is what makes rank 0's
    /// default placement deterministic. `constrained` answers whether a host
    /// satisfies a rank's hard `on` expression, or the manifest's own for a
    /// rank that set none, so a rule the caller holds for a whole set (a
    /// weekday reservation) binds every rank; the caller owns host-set
    /// resolution, so this module stays free of it.
    ///
    /// # Errors
    ///
    /// [`AdmissionFailure`] naming which rule was not met.
    pub fn admit(
        &self,
        candidates: &[(Host, u32)],
        constrained: &dyn Fn(&str, &Host) -> bool,
    ) -> Result<Admission, AdmissionFailure> {
        let unlimited = Limits {
            max_hosts_per_op: usize::MAX,
            max_jobs_per_manifest: usize::MAX,
            max_running_per_manifest: usize::MAX,
            max_tenants: usize::MAX,
            autoconfirm_max_hosts: usize::MAX,
            ..Limits::default()
        };
        self.admit_with_limits_and_budget(
            candidates,
            constrained,
            &unlimited,
            None,
            DEFAULT_ADMISSION_SEARCH_BUDGET,
        )
    }

    /// Places the gang with configured rank, concurrency, tenant and host
    /// limits.
    ///
    /// `max_parallel` is an optional caller cap (for example a CLI flag). It
    /// can only lower the configured limit. A gang may use fewer than
    /// `workers` ranks when and only when `min_workers < workers`; otherwise a
    /// cap that is below the requested size is a refusal.
    ///
    /// # Errors
    ///
    /// [`AdmissionFailure::LimitExceeded`] for a hard cap,
    /// [`AdmissionFailure::SearchExhausted`] when the bounded search cannot
    /// establish a result, or another [`AdmissionFailure`] naming an invalid
    /// placement.
    pub fn admit_with_limits(
        &self,
        candidates: &[(Host, u32)],
        constrained: &dyn Fn(&str, &Host) -> bool,
        limits: &Limits,
        max_parallel: Option<usize>,
    ) -> Result<Admission, AdmissionFailure> {
        self.admit_with_limits_and_budget(
            candidates,
            constrained,
            limits,
            max_parallel,
            DEFAULT_ADMISSION_SEARCH_BUDGET,
        )
    }

    /// [`Self::admit_with_limits`] with an explicit deterministic search
    /// budget.
    ///
    /// The budget counts search states, not wall-clock time. A zero budget is
    /// useful to a caller that wants to probe whether a plan is immediately
    /// decidable, and is reported as [`AdmissionFailure::SearchExhausted`].
    ///
    /// # Errors
    ///
    /// As [`Self::admit_with_limits`], with a distinct
    /// [`AdmissionFailure::SearchExhausted`] when the supplied budget is too
    /// small to establish a result.
    #[allow(clippy::too_many_lines)]
    pub fn admit_with_limits_and_budget(
        &self,
        candidates: &[(Host, u32)],
        constrained: &dyn Fn(&str, &Host) -> bool,
        limits: &Limits,
        max_parallel: Option<usize>,
        search_budget: usize,
    ) -> Result<Admission, AdmissionFailure> {
        let workers = usize::try_from(self.workers).unwrap_or(usize::MAX);
        let min_workers = usize::try_from(self.min_workers).unwrap_or(usize::MAX);

        if candidates.len() > limits.max_hosts_per_op {
            return Err(AdmissionFailure::LimitExceeded {
                limit: "max_hosts_per_op",
                requested: candidates.len(),
                allowed: limits.max_hosts_per_op,
            });
        }

        // Unlike a running cap, this is the manifest expansion bound. A
        // quorum changes how many ranks can launch, but it does not make a
        // manifest that declares an over-sized rank set safe to expand.
        if workers > limits.max_jobs_per_manifest {
            return Err(AdmissionFailure::LimitExceeded {
                limit: "max_jobs_per_manifest",
                requested: workers,
                allowed: limits.max_jobs_per_manifest,
            });
        }

        // A rank is one running job. Every applicable cap contributes to the
        // same upper bound, and a manifest or caller override can lower the
        // configured running cap but never raise it.
        let mut cap = limits.max_jobs_per_manifest;
        let mut cap_name = "max_jobs_per_manifest";
        if limits.max_running_per_manifest < cap {
            cap = limits.max_running_per_manifest;
            cap_name = "max_running_per_manifest";
        }
        if let Some(manifest_cap) = self.max_parallel
            && manifest_cap < cap
        {
            cap = manifest_cap;
            cap_name = "max_parallel";
        }
        if let Some(requested_cap) = max_parallel
            && requested_cap < cap
        {
            cap = requested_cap;
            cap_name = "max_parallel";
        }

        // A full gang may not be silently serialized or truncated. A declared
        // quorum is the only permission to lower the requested rank count.
        if min_workers == workers && workers > cap {
            return Err(AdmissionFailure::LimitExceeded {
                limit: cap_name,
                requested: workers,
                allowed: cap,
            });
        }

        let mandatory: Vec<usize> = self
            .ranks
            .iter()
            .enumerate()
            .filter_map(|(index, rank)| (rank.rank == 0 || rank.on.is_some()).then_some(index))
            .collect();
        if mandatory.len() > cap {
            return Err(AdmissionFailure::LimitExceeded {
                limit: cap_name,
                requested: mandatory.len(),
                allowed: cap,
            });
        }
        if mandatory.len() > workers {
            // `from_manifest` currently always creates rank 0 and every rank
            // is within `workers`; retain this guard if that representation is
            // ever changed.
            return Err(AdmissionFailure::LimitExceeded {
                limit: cap_name,
                requested: mandatory.len(),
                allowed: workers,
            });
        }

        let max_target = workers.min(cap);
        let min_target = min_workers.max(mandatory.len());

        // Build eligibility once. It is both the source of deterministic host
        // order and the cheap proof for a hard rank that has no possible host.
        let eligibility: Vec<Vec<usize>> = self
            .ranks
            .iter()
            .map(|rank| {
                candidates
                    .iter()
                    .enumerate()
                    .filter_map(|(index, (host, _))| {
                        let tags_ok = rank
                            .require
                            .iter()
                            .all(|tag| host.tags.iter().any(|host_tag| host_tag == tag));
                        let constraint_ok =
                            constrained(rank.on.as_deref().unwrap_or(&self.on), host);
                        (tags_ok && constraint_ok).then_some(index)
                    })
                    .collect()
            })
            .collect();

        for &rank_index in &mandatory {
            if eligibility[rank_index].is_empty() {
                let rank = &self.ranks[rank_index];
                if let Some(constraint) = &rank.on {
                    return Err(AdmissionFailure::RankUnplaceable {
                        rank: rank.rank,
                        constraint: constraint.clone(),
                    });
                }
                return Err(AdmissionFailure::NoCoordinator {
                    reason: format!(
                        "it needs {} slot(s) plus any tags it requires, and no candidate host satisfies its constraints",
                        rank.slots
                    ),
                });
            }
        }

        if limits.max_tenants == 0
            && mandatory
                .iter()
                .any(|&rank_index| self.ranks[rank_index].slots == 0)
        {
            return Err(AdmissionFailure::LimitExceeded {
                limit: "max_tenants",
                requested: 1,
                allowed: limits.max_tenants,
            });
        }

        // max_target may be below quorum only when the quorum is impossible to
        // meet under a declared cap. Report that cap before spending search
        // work. The `min_target` comparison also covers max_tenants=0 below.
        if max_target < min_target {
            return Err(AdmissionFailure::LimitExceeded {
                limit: cap_name,
                requested: min_target,
                allowed: max_target,
            });
        }

        let order = search_order(self, &eligibility);
        let mut budget = SearchBudget {
            limit: search_budget,
            explored: 0,
        };
        let mut below_quorum = None;

        // Try the largest admissible world first. If the declared quorum is
        // lower, a smaller target may be selected after a failed larger one;
        // no rank is ever dropped simply because the greedy first choice got
        // stuck.
        for target in (mandatory.len()..=max_target).rev() {
            let mut solver = AdmissionSearch {
                plan: self,
                eligibility: &eligibility,
                order: &order,
                target,
                placement: self.placement,
                max_tenants: limits.max_tenants,
                exhaustive: self.ranks.len() <= 8 && candidates.len() <= 6,
                budget: &mut budget,
                free: candidates.iter().map(|(_, slots)| *slots).collect(),
                used: vec![0; candidates.len()],
                tenants: vec![0; candidates.len()],
                selected: vec![None; self.ranks.len()],
                best: None,
            };
            let search_result = solver.solve(0, 0);
            let search_result =
                if solver.exhaustive && matches!(&search_result, SearchResult::NoSolution) {
                    solver
                        .best
                        .take()
                        .map_or(SearchResult::NoSolution, |(selected, _)| {
                            SearchResult::Found(selected)
                        })
                } else {
                    search_result
                };
            match search_result {
                SearchResult::Found(selected) => {
                    let assignments = assignments_from_selection(self, candidates, &selected);
                    if target < min_workers {
                        below_quorum = Some(target);
                        continue;
                    }
                    return self.rendezvous_facts(assignments, candidates);
                }
                SearchResult::NoSolution => {}
                SearchResult::Exhausted => {
                    return Err(AdmissionFailure::SearchExhausted {
                        explored: budget.explored,
                        budget: budget.limit,
                    });
                }
            }
        }

        if let Some(admitted) = below_quorum {
            return Err(AdmissionFailure::BelowQuorum {
                admitted,
                needed: min_workers,
            });
        }

        // The search can fail even when each mandatory rank was eligible in
        // isolation: two hard ranks may contend for the same last host. Keep
        // the diagnostic tied to the hard requirement that made the joint
        // placement impossible rather than blaming an unconstrained
        // coordinator merely because it appears first in rank order.
        for (rank_index, rank) in self.ranks.iter().enumerate() {
            if rank.on.is_some()
                && !eligibility[rank_index]
                    .iter()
                    .any(|&host_index| candidates[host_index].1 >= rank.slots)
            {
                return Err(AdmissionFailure::RankUnplaceable {
                    rank: rank.rank,
                    constraint: rank
                        .on
                        .clone()
                        .unwrap_or_else(|| "rank requirements".to_owned()),
                });
            }
        }
        if let Some((rank_index, rank)) = self
            .ranks
            .iter()
            .enumerate()
            .find(|(_, rank)| rank.rank == 0 && rank.on.is_none())
            && !eligibility[rank_index]
                .iter()
                .any(|&host_index| candidates[host_index].1 >= rank.slots)
        {
            let wanted = rank.slots;
            return Err(AdmissionFailure::NoCoordinator {
                reason: format!(
                    "it needs {wanted} slot(s) plus any tags it requires, and no candidate host had room"
                ),
            });
        }
        if let Some(rank) = self.ranks.iter().find(|rank| rank.on.is_some()) {
            return Err(AdmissionFailure::RankUnplaceable {
                rank: rank.rank,
                constraint: rank
                    .on
                    .clone()
                    .unwrap_or_else(|| "rank requirements".to_owned()),
            });
        }
        Err(AdmissionFailure::BelowQuorum {
            admitted: 0,
            needed: min_workers,
        })
    }

    /// Turns a placement into the addresses every rank will be told about.
    ///
    /// Separated from the placement search because the two answer different
    /// questions — "who goes where" and "how do they find each other" — and
    /// because a peer address that does not exist has to fail the whole gang
    /// rather than one rank.
    fn rendezvous_facts(
        &self,
        assignments: Vec<Assignment>,
        candidates: &[(Host, u32)],
    ) -> Result<Admission, AdmissionFailure> {
        // A worker's own listening port is `worker_port_base + local_rank`, and
        // `local_rank` counts up per host — so `pack` on a high base runs off
        // the end of the port range. Checked here because this is the first
        // point at which the number of ranks per host is known.
        if let Some(base) = self.worker_port_base {
            for assignment in &assignments {
                let port = u32::from(base) + assignment.local_rank;
                if port > u32::from(u16::MAX) {
                    return Err(AdmissionFailure::WorkerPortOutOfRange {
                        base,
                        ranks: assignment.local_rank + 1,
                        host: assignment.host.clone(),
                        port,
                    });
                }
            }
        }

        // Every admitted host must be reachable *by the other targets*, not
        // merely by this client.
        let mut addresses = BTreeMap::new();
        for assignment in &assignments {
            let Some((host, _)) = candidates.iter().find(|(h, _)| h.name == assignment.host) else {
                continue;
            };
            let Some(peer) = peer_address(host) else {
                return Err(AdmissionFailure::NoPeerAddress {
                    host: host.name.clone(),
                    addr: host.addr.clone(),
                });
            };
            addresses.insert(assignment.rank, peer);
        }

        // Rank 0 by name, not "whichever sorted first". The two agree now that
        // rank 0's absence is refused by `admit`, and saying which one is meant
        // keeps them agreeing if the ordering ever changes.
        let coord_addr = addresses
            .get(&0)
            .or_else(|| assignments.first().and_then(|a| addresses.get(&a.rank)))
            .cloned()
            .unwrap_or_default();
        let peers = assignments
            .iter()
            .map(|a| {
                let port = match self.worker_port_base {
                    Some(base) => u32::from(base) + a.local_rank,
                    None => u32::from(self.coord_port),
                };
                let address = addresses.get(&a.rank).cloned().unwrap_or_default();
                endpoint_u32(&address, port)
            })
            .collect();

        Ok(Admission {
            world_size: u32::try_from(assignments.len()).unwrap_or(u32::MAX),
            assignments,
            coord_addr,
            coord_port: self.coord_port,
            peers,
        })
    }
}

/// Counts recursive search states globally across candidate world sizes.
struct SearchBudget {
    limit: usize,
    explored: usize,
}

enum SearchResult {
    Found(Vec<Option<usize>>),
    NoSolution,
    Exhausted,
}

/// Deterministic bounded backtracking search for one exact admitted count.
struct AdmissionSearch<'a> {
    plan: &'a GangPlan,
    eligibility: &'a [Vec<usize>],
    order: &'a [usize],
    target: usize,
    placement: Placement,
    max_tenants: usize,
    exhaustive: bool,
    budget: &'a mut SearchBudget,
    free: Vec<u32>,
    used: Vec<usize>,
    tenants: Vec<usize>,
    selected: Vec<Option<usize>>,
    best: Option<(Vec<Option<usize>>, PlacementScore)>,
}

impl AdmissionSearch<'_> {
    fn solve(&mut self, position: usize, admitted: usize) -> SearchResult {
        if self.budget.explored >= self.budget.limit {
            return SearchResult::Exhausted;
        }
        self.budget.explored += 1;

        let remaining = self.order.len().saturating_sub(position);
        if admitted > self.target || admitted + remaining < self.target {
            return SearchResult::NoSolution;
        }
        if position == self.order.len() {
            return if admitted == self.target {
                if self.exhaustive {
                    self.record_best();
                    SearchResult::NoSolution
                } else {
                    SearchResult::Found(self.selected.clone())
                }
            } else {
                SearchResult::NoSolution
            };
        }

        let rank_index = self.order[position];
        let rank = &self.plan.ranks[rank_index];
        let mandatory = rank.rank == 0 || rank.on.is_some();
        let choices = self.ordered_choices(rank_index);

        // Include choices first. For equal objective scores this gives the
        // lowest candidate index, preserving the host-set order as the final
        // deterministic tie breaker.
        for host_index in choices {
            self.selected[rank_index] = Some(host_index);
            self.free[host_index] -= rank.slots;
            self.used[host_index] += 1;
            if rank.slots == 0 {
                self.tenants[host_index] += 1;
            }

            let result = self.solve(position + 1, admitted + 1);

            if rank.slots == 0 {
                self.tenants[host_index] -= 1;
            }
            self.used[host_index] -= 1;
            self.free[host_index] += rank.slots;
            self.selected[rank_index] = None;

            match result {
                SearchResult::Found(selected) => return SearchResult::Found(selected),
                SearchResult::Exhausted => return SearchResult::Exhausted,
                SearchResult::NoSolution => {}
            }
        }

        // An unconstrained rank may be omitted only when the declared quorum
        // or an explicit cap leaves room for a smaller world. Hard `on` ranks
        // and rank 0 never take this branch.
        if !mandatory {
            return self.solve(position + 1, admitted);
        }
        SearchResult::NoSolution
    }

    fn ordered_choices(&self, rank_index: usize) -> Vec<usize> {
        let rank = &self.plan.ranks[rank_index];
        let mut choices: Vec<usize> = self.eligibility[rank_index]
            .iter()
            .copied()
            .filter(|&host_index| {
                self.free[host_index] >= rank.slots
                    && (rank.slots != 0 || self.tenants[host_index] < self.max_tenants)
            })
            .collect();
        choices.sort_by_key(|&host_index| match self.placement {
            // One rank per host while possible. Candidate order remains the
            // stable tie-breaker after the current rank count.
            Placement::Spread => (self.used[host_index] as u64, host_index),
            // The lowest remaining capacity is the fullest host, matching the
            // old pack preference while still allowing backtracking.
            Placement::Pack => (u64::from(self.free[host_index]), host_index),
        });
        choices
    }

    fn record_best(&mut self) {
        let score = PlacementScore::for_selection(self.placement, &self.used, &self.selected);
        let replace = self
            .best
            .as_ref()
            .is_none_or(|(_, current)| score.is_better_than(current));
        if replace {
            self.best = Some((self.selected.clone(), score));
        }
    }
}

/// Lexicographic tie-break score for a fixed admitted rank count.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PlacementScore {
    objective: Vec<i64>,
    assignment: Vec<usize>,
}

impl PlacementScore {
    fn for_selection(placement: Placement, used: &[usize], selected: &[Option<usize>]) -> Self {
        let distinct = used.iter().filter(|count| **count != 0).count();
        let mut distribution: Vec<usize> =
            used.iter().copied().filter(|count| *count != 0).collect();
        distribution.sort_unstable_by(|left, right| right.cmp(left));
        let mut objective = Vec::with_capacity(distribution.len() + 1);
        match placement {
            Placement::Spread => {
                objective.push(i64::try_from(distinct).unwrap_or(i64::MAX));
                objective.extend(
                    distribution
                        .into_iter()
                        .map(|count| -i64::try_from(count).unwrap_or(i64::MAX)),
                );
            }
            Placement::Pack => {
                objective.push(-i64::try_from(distinct).unwrap_or(i64::MAX));
                objective.extend(
                    distribution
                        .into_iter()
                        .map(|count| i64::try_from(count).unwrap_or(i64::MAX)),
                );
            }
        }
        let assignment = selected
            .iter()
            .map(|host| host.unwrap_or(usize::MAX))
            .collect();
        Self {
            objective,
            assignment,
        }
    }

    fn is_better_than(&self, other: &Self) -> bool {
        self.objective
            .cmp(&other.objective)
            .then_with(|| other.assignment.cmp(&self.assignment))
            == cmp::Ordering::Greater
    }
}

/// Ranks with hard or narrow requirements are visited first. This is a search
/// ordering heuristic only; unlike the former greedy planner, every allowed
/// branch remains available to backtracking.
fn search_order(plan: &GangPlan, eligibility: &[Vec<usize>]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..plan.ranks.len()).collect();
    order.sort_by_key(|&rank_index| {
        let rank = &plan.ranks[rank_index];
        // A tag-constrained worker must get first claim on its host even when
        // rank 0 is otherwise unconstrained. Rank 0 remains mandatory; this
        // ordering only prevents it from consuming a host needed by a narrow
        // optional rank before backtracking has a chance to place both.
        let hard = rank.on.is_some();
        let constrained = hard || !rank.require.is_empty();
        (
            if hard {
                0_u8
            } else if constrained {
                1
            } else if rank.rank == 0 {
                2
            } else {
                3
            },
            eligibility[rank_index].len(),
            rank.rank,
        )
    });
    order
}

/// Converts a search selection into rank-ordered assignments and computes the
/// local rank from that final order rather than from the search heuristic.
fn assignments_from_selection(
    plan: &GangPlan,
    candidates: &[(Host, u32)],
    selected: &[Option<usize>],
) -> Vec<Assignment> {
    let mut local_ranks = vec![0_u32; candidates.len()];
    let mut assignments = Vec::new();
    for (rank_index, selected_host) in selected.iter().enumerate() {
        let Some(host_index) = selected_host else {
            continue;
        };
        let rank = &plan.ranks[rank_index];
        let local_rank = local_ranks[*host_index];
        local_ranks[*host_index] += 1;
        assignments.push(Assignment {
            rank: rank.rank,
            host: candidates[*host_index].0.name.clone(),
            local_rank,
            slots: rank.slots,
        });
    }
    assignments.sort_by_key(|assignment| assignment.rank);
    assignments
}

/// Which ranks a `[rank.*]` block applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RankMatcher {
    Exactly(u32),
    From(u32),
    Range { start: u32, end: u32 },
}

impl RankMatcher {
    /// Parses `N`, `N..`, `N..M` (end-exclusive) or `N..=M`.
    fn parse(key: &str) -> Option<Self> {
        let key = key.trim();
        if let Ok(exact) = key.parse::<u32>() {
            return Some(Self::Exactly(exact));
        }
        let (start, rest) = key.split_once("..")?;
        let start: u32 = start.trim().parse().ok()?;
        let rest = rest.trim();
        if rest.is_empty() {
            return Some(Self::From(start));
        }
        if let Some(inclusive) = rest.strip_prefix('=') {
            let end: u32 = inclusive.trim().parse().ok()?;
            return Some(Self::Range {
                start,
                end: end.saturating_add(1),
            });
        }
        let end: u32 = rest.parse().ok()?;
        Some(Self::Range { start, end })
    }

    fn matches(self, rank: u32) -> bool {
        match self {
            Self::Exactly(n) => rank == n,
            Self::From(n) => rank >= n,
            Self::Range { start, end } => rank >= start && rank < end,
        }
    }

    /// How many ranks this could match; smaller is more specific.
    fn width(self) -> u32 {
        match self {
            Self::Exactly(_) => 1,
            Self::From(_) => u32::MAX,
            Self::Range { start, end } => end.saturating_sub(start),
        }
    }
}

/// Applies an override block over a base job specification.
///
/// Absent keys inherit; present keys replace. `env` merges key by key, because
/// a rank that sets one variable should not lose the base block's others.
fn merge(base: &JobSpec, over: &JobSpec) -> JobSpec {
    let mut env = base.env.clone();
    for (key, value) in &over.env {
        env.insert(key.clone(), value.clone());
    }
    JobSpec {
        cwd: over.cwd.clone().or_else(|| base.cwd.clone()),
        command: over.command.clone().or_else(|| base.command.clone()),
        env,
        tag: over.tag.clone().or_else(|| base.tag.clone()),
        slots_per_job: over.slots_per_job.or(base.slots_per_job),
        on: over.on.clone().or_else(|| base.on.clone()),
        require: over.require.clone().or_else(|| base.require.clone()),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "gang/tests.rs"]
mod tests;
