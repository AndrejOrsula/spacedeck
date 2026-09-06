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

use crate::inventory::Host;
use crate::manifest::{JobSpec, Manifest};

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

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
    #[error("only {admitted} of {needed} rank(s) could be placed; the gang waits rather than launching partially")]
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
    #[error("host {host} has no peer_addr, and its addr {addr:?} is a bare name that other targets may not resolve; set peer_addr in the inventory")]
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
    #[error("rank {rank} requires {constraint}, which no host with room satisfies; the gang waits rather than misplacing it")]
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
    #[error("rank 0 could not be placed ({reason}), and every other rank is told to rendezvous with it; the gang waits rather than launching without a coordinator")]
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
    #[error("worker_port_base = {base} plus {ranks} rank(s) on {host} reaches port {port}, which is past 65535; lower worker_port_base or spread the gang")]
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
            format!("{}:{}", self.coord_addr, self.coord_port),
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
        if rank == 0 {
            if let Some(path) = hostfile_path {
                env.insert(Self::HOSTFILE_ENV.to_owned(), path.to_owned());
            }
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
            let addr = peer.rsplit_once(':').map_or(peer.as_str(), |(a, _)| a);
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

/// Whether a host has an address other *targets* can use.
///
/// An explicit `peer_addr` always wins. Failing that, an `addr` that is an IP
/// literal or a dotted name is taken as fleet-resolvable. A bare label like
/// `edge` is refused, because it is exactly as likely to be an `~/.ssh/config`
/// alias — which means nothing on another machine — as it is to be a resolvable
/// hostname, and the failure mode of guessing wrong is a silent hang.
#[must_use]
pub fn peer_address(host: &Host) -> Option<String> {
    if let Some(peer) = &host.peer_addr {
        if !peer.is_empty() {
            return Some(peer.clone());
        }
    }
    let addr = host.addr.trim();
    let looks_routable = addr.contains('.') || addr.contains(':');
    if looks_routable {
        Some(addr.to_owned())
    } else {
        None
    }
}

impl GangPlan {
    /// Builds a gang plan from a manifest.
    ///
    /// # Errors
    ///
    /// Any [`GangError`].
    pub fn from_manifest(manifest: &Manifest) -> Result<Self, GangError> {
        let name = manifest.manifest.name.clone();
        if manifest.manifest.kind != crate::manifest::ManifestKind::Gang {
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

        let placement = match &manifest.manifest.placement {
            Some(text) => Placement::parse(text).ok_or_else(|| GangError::BadValue {
                name: name.clone(),
                key: "placement",
                value: text.clone(),
                accepted: "\"spread\" or \"pack\"",
            })?,
            None => Placement::default(),
        };
        let on_worker_exit = match &manifest.manifest.on_worker_exit {
            Some(text) => OnWorkerExit::parse(text).ok_or_else(|| GangError::BadValue {
                name: name.clone(),
                key: "on_worker_exit",
                value: text.clone(),
                accepted: "\"kill\", \"notify\" or \"ignore\"",
            })?,
            None => OnWorkerExit::default(),
        };

        let mut overrides = Vec::new();
        for (key, spec) in &manifest.rank {
            let matcher = RankMatcher::parse(key).ok_or_else(|| GangError::BadRankKey {
                name: name.clone(),
                key: key.clone(),
            })?;
            overrides.push((matcher, spec.clone()));
        }
        // Narrower blocks win, so `[rank.0]` beats `[rank."0.."]` however the
        // file ordered them.
        overrides.sort_by_key(|(matcher, _)| std::cmp::Reverse(matcher.width()));

        let ranks = (0..workers)
            .map(|rank| {
                let mut job = manifest.job.clone();
                for (matcher, spec) in &overrides {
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
            .collect();

        Ok(Self {
            name,
            workers,
            min_workers,
            placement,
            coord_port: manifest.manifest.coord_port.unwrap_or(DEFAULT_COORD_PORT),
            worker_port_base: manifest.manifest.worker_port_base,
            on_worker_exit,
            ranks,
        })
    }

    /// Places the gang, or explains why it cannot be placed.
    ///
    /// `candidates` are hosts with the slots each currently has free, in the
    /// order the `on` expression produced — which is what makes rank 0's
    /// default placement deterministic. `constrained` answers whether a host
    /// satisfies a rank's hard `on` expression; the caller owns host-set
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
        let mut free: Vec<(usize, u32)> = candidates
            .iter()
            .enumerate()
            .map(|(index, (_, slots))| (index, *slots))
            .collect();
        let mut per_host: BTreeMap<usize, u32> = BTreeMap::new();
        let mut assignments = Vec::new();

        // Constrained ranks first. A rank that can only go one place has to be
        // decided before the unconstrained ones eat its host — the reason
        // "search for a feasible assignment" is not the same as "walk the
        // ranks in order".
        let mut order: Vec<&RankRequirement> = self.ranks.iter().collect();
        order.sort_by_key(|rank| (rank.on.is_none(), rank.rank));

        for rank in order {
            let choice = free
                .iter()
                .filter(|(index, slots)| {
                    let (host, _) = &candidates[*index];
                    let tags_ok = rank
                        .require
                        .iter()
                        .all(|t| host.tags.iter().any(|h| h == t));
                    let constraint_ok = rank.on.as_ref().is_none_or(|on| constrained(on, host));
                    tags_ok && constraint_ok && *slots >= rank.slots
                })
                .min_by_key(|(index, slots)| match self.placement {
                    // Spread: the emptiest host first, so ranks land one per
                    // machine while machines remain.
                    Placement::Spread => (per_host.get(index).copied().unwrap_or(0), *index),
                    // Pack: the fullest host that still fits, so hosts fill
                    // before the next one is touched.
                    Placement::Pack => (*slots, *index),
                })
                .map(|(index, _)| *index);

            let Some(index) = choice else {
                if let Some(constraint) = &rank.on {
                    // A hard constraint that cannot be met fails the gang
                    // outright rather than degrading to "anywhere".
                    return Err(AdmissionFailure::RankUnplaceable {
                        rank: rank.rank,
                        constraint: constraint.clone(),
                    });
                }
                continue;
            };

            let local_rank = per_host.entry(index).or_default();
            assignments.push(Assignment {
                rank: rank.rank,
                host: candidates[index].0.name.clone(),
                local_rank: *local_rank,
                slots: rank.slots,
            });
            *local_rank += 1;
            for entry in &mut free {
                if entry.0 == index {
                    entry.1 = entry.1.saturating_sub(rank.slots);
                }
            }
        }

        // Quorum counts *ranks*. Slots were the feasibility test above, and
        // conflating the two is satisfied by four runners and no coordinator.
        if assignments.len() < self.min_workers as usize {
            return Err(AdmissionFailure::BelowQuorum {
                admitted: assignments.len(),
                needed: self.min_workers as usize,
            });
        }
        // …and counting ranks is not sufficient on its own, because the ranks
        // are not interchangeable. Rank 0 is what every other rank is pointed
        // at, so a gang admitted without it aims its whole rendezvous at
        // whichever worker happened to sort first. A tolerant `min_workers`,
        // which is the ordinary configuration, is exactly what lets that
        // through.
        if self.ranks.iter().any(|r| r.rank == 0) && !assignments.iter().any(|a| a.rank == 0) {
            let wanted = self
                .ranks
                .iter()
                .find(|r| r.rank == 0)
                .map_or(0, |r| r.slots);
            return Err(AdmissionFailure::NoCoordinator {
                reason: format!(
                    "it needs {wanted} slot(s) plus any tags it requires, and no candidate host \
                     had both once the constrained ranks were placed"
                ),
            });
        }
        assignments.sort_by_key(|a| a.rank);
        self.rendezvous_facts(assignments, candidates)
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
                format!(
                    "{}:{port}",
                    addresses.get(&a.rank).cloned().unwrap_or_default()
                )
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
mod tests {
    use super::*;

    fn host(name: &str, tags: &[&str], peer: Option<&str>) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            peer_addr: peer.map(ToOwned::to_owned),
            tags: tags.iter().map(|t| (*t).to_owned()).collect(),
            gpus: 1,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    /// The flagship shape from the use cases: rank 0 runs a different command
    /// at zero slots, ranks 1.. run trials at one slot each.
    const ACTOR_LEARNER: &str = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge,@queues"
workers = 4
coord_port = 5555
placement = "spread"
on_worker_exit = "kill"

[job]
command = ["python", "main.py", "--role", "{role}", "--rank", "{rank}"]
slots_per_job = 1

[job.env]
MASTER_ADDR = "{coord_addr}"
MASTER_PORT = "{coord_port}"

[rank.0]
slots_per_job = 0
command = ["python", "learner.py"]
"#;

    fn plan() -> GangPlan {
        GangPlan::from_manifest(&Manifest::from_toml(ACTOR_LEARNER).unwrap()).unwrap()
    }

    fn always(_: &str, _: &Host) -> bool {
        true
    }

    #[test]
    fn a_rank_override_changes_the_command_and_the_cost() {
        // The case that makes gangs worth having: not N identical workers.
        let plan = plan();
        assert_eq!(plan.ranks[0].slots, 0);
        assert_eq!(plan.ranks[1].slots, 1);
        assert_eq!(plan.ranks[0].role, Role::Coordinator);
        assert_eq!(plan.ranks[3].role, Role::Worker);
        let crate::manifest::Command::Argv(argv) = plan.ranks[0].job.command.clone().unwrap()
        else {
            panic!("expected argv")
        };
        assert_eq!(argv, vec!["python", "learner.py"]);
    }

    #[test]
    fn an_override_inherits_the_keys_it_does_not_set() {
        // Rank 0 sets no env, so it must still get the base block's.
        let plan = plan();
        assert_eq!(plan.ranks[0].job.env["MASTER_ADDR"], "{coord_addr}");
    }

    #[test]
    fn quorum_counts_ranks_and_not_slots() {
        // Four ranks costing three slots. The naive "find slots for at least
        // min_workers" reading is satisfied by three runners and no
        // coordinator, which is not this gang.
        let plan = plan();
        let total: u32 = plan.ranks.iter().map(|r| r.slots).sum();
        assert_eq!(plan.workers, 4);
        assert_eq!(total, 3);

        let candidates = vec![
            (host("edge", &[], Some("10.254.0.2")), 1),
            (host("queue1", &[], Some("192.0.2.1")), 1),
            (host("queue2", &[], Some("192.0.2.2")), 1),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        assert_eq!(admission.world_size, 4);
    }

    #[test]
    fn spread_puts_one_rank_per_host_while_hosts_remain() {
        let plan = plan();
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 4),
            (host("b", &[], Some("10.254.0.3")), 4),
            (host("c", &[], Some("10.254.0.4")), 4),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        let hosts: Vec<&str> = admission
            .assignments
            .iter()
            .map(|a| a.host.as_str())
            .collect();
        // Four ranks over three hosts: one each, then the fourth doubles up.
        assert_eq!(
            hosts
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            3
        );
    }

    #[test]
    fn pack_fills_a_host_before_touching_the_next() {
        let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 4),
            (host("b", &[], Some("10.254.0.3")), 4),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        let on_a = admission
            .assignments
            .iter()
            .filter(|x| x.host == "a")
            .count();
        assert!(on_a >= 3, "pack scattered: {:?}", admission.assignments);
    }

    #[test]
    fn a_gang_that_cannot_reach_quorum_waits_whole() {
        // No partial gangs: a fragment sits forever on a world_size that will
        // never arrive.
        let plan = plan();
        let candidates = vec![(host("only", &[], Some("10.254.0.2")), 1)];
        let error = plan.admit(&candidates, &always).unwrap_err();
        assert!(
            matches!(error, AdmissionFailure::BelowQuorum { .. }),
            "{error}"
        );
    }

    #[test]
    fn a_gang_whose_coordinator_does_not_fit_is_refused_rather_than_launched() {
        // Quorum counts ranks, and the ranks are not interchangeable. When the
        // coordinator is the *large* rank — the ordinary shape, since it is
        // usually the one holding the model — it is the first to fail to find
        // room. The workers then all fit, quorum passes, and every one of them
        // is told to rendezvous with `{coord}`, which resolved to the lowest
        // admitted rank: another worker, running worker code.
        //
        // `min_workers` below `workers` is the ordinary tolerant setting —
        // losing one worker out of four is survivable. Losing rank 0 is not,
        // and a count of admitted ranks cannot tell the two cases apart.
        let text = ACTOR_LEARNER
            .replace("workers = 4", "workers = 4\nmin_workers = 3")
            .replace("[rank.0]\nslots_per_job = 0", "[rank.0]\nslots_per_job = 8");
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        assert_eq!(plan.ranks[0].slots, 8);
        assert_eq!(plan.min_workers, 3);

        // Room for every worker, and for no coordinator.
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 2),
            (host("b", &[], Some("10.254.0.3")), 2),
        ];
        let error = plan.admit(&candidates, &always).unwrap_err();
        assert!(
            matches!(error, AdmissionFailure::NoCoordinator { .. }),
            "{error}"
        );
    }

    #[test]
    fn the_coordinator_address_is_rank_zero_and_not_merely_the_first() {
        let plan = plan();
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 4),
            (host("b", &[], Some("10.254.0.3")), 4),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        let rank0 = admission
            .assignments
            .iter()
            .find(|a| a.rank == 0)
            .expect("rank 0 is admitted");
        let expected = if rank0.host == "a" {
            "10.254.0.2"
        } else {
            "10.254.0.3"
        };
        assert_eq!(admission.coord_addr, expected);
        // And every rank is pointed at it, which is the property that matters.
        for assignment in &admission.assignments {
            let vars = admission.rendezvous("g", assignment.rank, None);
            assert_eq!(vars.get("coord_addr").map(String::as_str), Some(expected));
        }
    }

    #[test]
    fn a_hard_rank_constraint_fails_the_gang_rather_than_degrading() {
        // `[rank.0] on = "edge"` that quietly becomes "anywhere" strands the
        // learner on a Queue while the big GPU idles.
        let text = format!("{ACTOR_LEARNER}on = \"edge\"\n");
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        assert_eq!(plan.ranks[0].on.as_deref(), Some("edge"));
        let candidates = vec![
            (host("queue1", &[], Some("192.0.2.1")), 4),
            (host("queue2", &[], Some("192.0.2.2")), 4),
        ];
        let only_edge = |expression: &str, host: &Host| host.name == expression;
        let error = plan.admit(&candidates, &only_edge).unwrap_err();
        assert!(
            matches!(error, AdmissionFailure::RankUnplaceable { rank: 0, .. }),
            "{error}"
        );
    }

    #[test]
    fn a_host_with_no_usable_peer_address_is_refused() {
        // Launching anyway produces a gang that hangs at rendezvous forever,
        // and the design guarantees spacedeck cannot see why.
        let plan = plan();
        let candidates = vec![
            (host("edge", &[], None), 4),
            (host("queue1", &[], Some("192.0.2.1")), 4),
        ];
        let error = plan.admit(&candidates, &always).unwrap_err();
        assert!(
            matches!(error, AdmissionFailure::NoPeerAddress { .. }),
            "{error}"
        );
    }

    #[test]
    fn a_dotted_address_counts_as_routable_and_a_bare_label_does_not() {
        assert_eq!(
            peer_address(&host("x", &[], None)).as_deref(),
            None,
            "a bare label is as likely to be an ssh alias as a hostname"
        );
        let mut dotted = host("x", &[], None);
        dotted.addr = "queue1.tailnet.ts.net".to_owned();
        assert_eq!(
            peer_address(&dotted).as_deref(),
            Some("queue1.tailnet.ts.net")
        );
        assert_eq!(
            peer_address(&host("x", &[], Some("192.0.2.1"))).as_deref(),
            Some("192.0.2.1")
        );
    }

    #[test]
    fn every_environment_variable_has_a_template_twin() {
        // Symmetry is the contract: nothing reachable one way only.
        let plan = plan();
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 4),
            (host("b", &[], Some("10.254.0.3")), 4),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        let vars = admission.rendezvous("g-1", 1, Some(5600));
        let env = admission.environment("g-1", 1, Some(5600), None);
        for key in vars.keys() {
            let twin = format!("SPACEDECK_{}", key.to_uppercase());
            assert!(env.contains_key(&twin), "{key} has no {twin}");
        }
        assert_eq!(vars["coord"], format!("{}:5555", admission.coord_addr));
        assert_eq!(vars["role"], "worker");
        assert_eq!(admission.rendezvous("g-1", 0, None)["role"], "coordinator");
    }

    #[test]
    fn a_worker_port_past_the_range_is_refused_rather_than_handed_out() {
        // `worker_port_base + local_rank` is computed in `u32`, so it does not
        // overflow — it produces a number no socket can bind and no peer can
        // dial, and hands it out in the peer list as `10.254.0.2:65600`. `pack`
        // is what makes it reachable, by putting many ranks on one host.
        let text = ACTOR_LEARNER
            .replace("placement = \"spread\"", "placement = \"pack\"")
            .replace(
                "coord_port = 5555",
                "coord_port = 5555\nworker_port_base = 65534",
            );
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        assert_eq!(plan.worker_port_base, Some(65534));

        // One host with room for the whole gang, so `pack` stacks all four
        // ranks on it and local_rank reaches 3.
        let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
        let error = plan.admit(&candidates, &always).unwrap_err();
        assert!(
            matches!(error, AdmissionFailure::WorkerPortOutOfRange { .. }),
            "{error}"
        );

        // A base that leaves room is untouched.
        let text = ACTOR_LEARNER
            .replace("placement = \"spread\"", "placement = \"pack\"")
            .replace(
                "coord_port = 5555",
                "coord_port = 5555\nworker_port_base = 6000",
            );
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        assert!(plan.admit(&candidates, &always).is_ok());
    }

    #[test]
    fn the_coordinator_port_is_never_offset_per_rank() {
        // A per-rank coordinator port gives every worker a different rendezvous
        // target, and nothing ever connects.
        let plan = plan();
        let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
        let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
        let packed = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        let admission = packed.admit(&candidates, &always).unwrap();
        let ports: std::collections::BTreeSet<String> = (0..4)
            .map(|rank| admission.rendezvous("g", rank, None)["coord_port"].clone())
            .collect();
        assert_eq!(ports.len(), 1, "the coordinator port varied by rank");
        drop(plan);
    }

    #[test]
    fn a_worker_port_base_gives_each_local_rank_its_own_port() {
        let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"").replace(
            "coord_port = 5555",
            "coord_port = 5555\nworker_port_base = 5600",
        );
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
        let admission = plan.admit(&candidates, &always).unwrap();
        let ports: Vec<String> = (0..4)
            .map(|rank| admission.rendezvous("g", rank, plan.worker_port_base)["bind_port"].clone())
            .collect();
        assert_eq!(ports, vec!["5600", "5601", "5602", "5603"]);
    }

    #[test]
    fn packed_peers_are_distinguishable_when_workers_have_their_own_ports() {
        // Under `pack` every rank shares a host, so a peer list built from the
        // coordinator's port alone is the same address repeated — a peer list
        // in shape only.
        let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"").replace(
            "coord_port = 5555",
            "coord_port = 5555\nworker_port_base = 5600",
        );
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
        let admission = plan.admit(&candidates, &always).unwrap();
        let unique: std::collections::BTreeSet<&String> = admission.peers.iter().collect();
        assert_eq!(unique.len(), admission.peers.len(), "{:?}", admission.peers);
        // The rendezvous target is still the one coordinator port.
        assert!(admission.rendezvous("g", 1, plan.worker_port_base)["coord"].ends_with(":5555"));
    }

    #[test]
    fn only_rank_zero_is_told_where_the_hostfile_is() {
        let plan = plan();
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 4),
            (host("b", &[], Some("10.254.0.3")), 4),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        assert!(admission
            .environment("g", 0, None, Some("/state/hostfile"))
            .contains_key("SPACEDECK_HOSTFILE"));
        assert!(!admission
            .environment("g", 1, None, Some("/state/hostfile"))
            .contains_key("SPACEDECK_HOSTFILE"));
    }

    #[test]
    fn the_hostfile_counts_processes_per_host() {
        // `slots=` here is MPI's meaning, not spacedeck's capacity meaning.
        let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 3),
            (host("b", &[], Some("10.254.0.3")), 3),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        let hostfile = admission.hostfile();
        let total: u32 = hostfile
            .lines()
            .filter_map(|l| {
                l.rsplit_once("slots=")
                    .and_then(|(_, n)| n.parse::<u32>().ok())
            })
            .sum();
        assert_eq!(total, admission.world_size);
    }

    #[test]
    fn the_hostfile_carries_addresses_other_machines_can_use() {
        // `mpirun` reads this file on the target and dials each host from
        // there. It used to carry inventory names, which `addr` is allowed to
        // be an `~/.ssh/config` alias for — meaningless anywhere but the
        // client. That is the failure exactly, in the one artifact that
        // leaves the client to be read by another program.
        let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        let candidates = vec![
            (host("a", &[], Some("10.254.0.2")), 3),
            (host("b", &[], Some("10.254.0.3")), 3),
        ];
        let admission = plan.admit(&candidates, &always).unwrap();
        let hostfile = admission.hostfile();

        assert!(hostfile.contains("10.254.0.2 slots="), "{hostfile}");
        for name in ["a slots=", "b slots="] {
            assert!(
                !hostfile.contains(name),
                "an inventory name reached the hostfile: {hostfile}"
            );
        }
        // Rank order, because mpirun maps processes to hosts in file order and
        // rank 0 has to be where the file says it is.
        let first = hostfile.lines().next().unwrap();
        let coordinator = admission.peers[0]
            .rsplit_once(':')
            .map_or(admission.peers[0].as_str(), |(a, _)| a);
        assert!(
            first.starts_with(coordinator),
            "rank 0's host must come first: {hostfile}"
        );
    }

    #[test]
    fn rank_ranges_are_accepted_and_the_narrower_block_wins() {
        let text = r#"
[manifest]
name = "ranged"
kind = "gang"
on = "@all"
workers = 6

[job]
command = ["run"]
slots_per_job = 1

[rank."1.."]
slots_per_job = 2

[rank.3]
slots_per_job = 4
"#;
        let plan = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap();
        let slots: Vec<u32> = plan.ranks.iter().map(|r| r.slots).collect();
        // Rank 0 keeps the base, 1.. takes 2, and the exact block for 3 beats
        // the open range whatever order the file listed them in.
        assert_eq!(slots, vec![1, 2, 2, 4, 2, 2]);
    }

    #[test]
    fn a_rank_key_that_is_not_a_rank_is_refused() {
        let text = r#"
[manifest]
name = "bad"
kind = "gang"
on = "@all"
workers = 2
[job]
command = ["run"]
[rank.workers]
slots_per_job = 1
"#;
        let error = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap_err();
        assert!(matches!(error, GangError::BadRankKey { .. }), "{error}");
    }

    #[test]
    fn a_quorum_larger_than_the_gang_is_refused() {
        let text = r#"
[manifest]
name = "impossible"
kind = "gang"
on = "@all"
workers = 2
min_workers = 5
[job]
command = ["run"]
"#;
        let error = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap_err();
        assert!(matches!(error, GangError::QuorumTooLarge { .. }), "{error}");
    }

    #[test]
    fn a_partial_admission_reports_the_count_it_actually_placed() {
        // World size is a placement-time truth: admitted below strength means
        // world_size is the admitted number, and nobody is topped up later.
        let text = ACTOR_LEARNER.replace("workers = 4", "workers = 4\nmin_workers = 2");
        let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
        let candidates = vec![(host("a", &[], Some("10.254.0.2")), 1)];
        let admission = plan.admit(&candidates, &always).unwrap();
        assert!(admission.world_size >= 2 && admission.world_size < 4);
        assert_eq!(
            admission.rendezvous("g", 0, None)["world_size"],
            admission.world_size.to_string()
        );
        assert_eq!(admission.peers.len(), admission.world_size as usize);
    }

    #[test]
    fn a_matrix_manifest_is_not_a_gang() {
        let text = r#"
[manifest]
name = "m"
on = "edge"
[job]
command = ["run"]
"#;
        let error = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap_err();
        assert!(matches!(error, GangError::NotAGang { .. }), "{error}");
    }
}
