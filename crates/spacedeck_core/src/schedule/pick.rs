//! One host for a command that runs now: the matrix placement path for a
//! one-slot job, behind `run --pick`.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::jobs::JobClient;
use crate::manifest::{PlacementPolicy, PlannedJob, Prefer, Unattended, Window};

use super::placement::{AdmissionResult, IdentityRefusal};
use super::{Candidate, Exclusion, placement};
use crate::manifest;
use crate::telemetry::Sampler;
use jiff::Timestamp;

/// What a pick weighs beyond the host set: the admission keys a
/// manifest would carry, and the directory the command runs in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PickOptions {
    /// A local-time window, including optional whole weekdays; outside it every
    /// host is excluded and none is contacted.
    pub window: Option<Window>,
    /// Free-disk floor and foreign-session rule, as a manifest's.
    pub policy: PlacementPolicy,
    /// Which of equally free hosts to take.
    pub prefer: Option<Prefer>,
    /// Where the command runs, measured for the disk floor and `most-disk`;
    /// the home directory when unset.
    pub cwd: Option<String>,
}

impl PickOptions {
    /// The manifest options accepted by the MCP `run` tool and
    /// `POST /api/v1/run`: the window is
    /// checked as a manifest's is: a loadable timezone, two distinct strict
    /// times and no duplicate whole weekdays. The floor is a size such as `200G`.
    ///
    /// # Errors
    ///
    /// The sentence a face refuses with as `invalid_arguments`, before any
    /// host is contacted.
    pub fn try_from_keys(
        window: Option<Window>,
        min_disk_avail: Option<&str>,
        unattended: Option<Unattended>,
        prefer: Option<Prefer>,
        cwd: Option<String>,
    ) -> Result<Self, String> {
        if let Some(window) = &window {
            window
                .contains(Timestamp::now())
                .map_err(|error| error.to_string())?;
            window
                .validate()
                .map_err(|message| format!("window: {message}"))?;
        }
        let min_disk_kib = min_disk_avail
            .map(|raw| {
                manifest::parse_size_kib(raw).ok_or_else(|| {
                    format!("min_disk_avail {raw:?} is not a size such as 200G or 512M")
                })
            })
            .transpose()?;
        Ok(Self {
            window,
            policy: PlacementPolicy {
                min_disk_kib,
                unattended,
            },
            prefer,
            cwd,
        })
    }

    /// The effective policy as a run approval binds it, so a
    /// confirmation whose policy changed does not match its token. The
    /// working directory is left out: the run payload's script carries it.
    #[must_use]
    pub fn approval(&self) -> serde_json::Value {
        serde_json::json!({
            "window": self.window,
            "min_disk_kib": self.policy.min_disk_kib,
            "unattended_idle_hours": self.policy.unattended.as_ref().map(|u| u.idle_hours),
            "prefer": self.prefer.map(|prefer| prefer.to_string()),
        })
    }

    /// Whether the pick needs target telemetry: an admission key or a
    /// preference, as a drain round decides.
    fn needs_telemetry(&self) -> bool {
        self.policy.is_active() || self.prefer.is_some()
    }

    /// The directories the placement read measures: the command's own when
    /// a disk floor or `most-disk` asks, and nothing otherwise.
    fn disk_paths(&self) -> Vec<String> {
        if self.policy.min_disk_kib.is_some() || self.prefer == Some(Prefer::MostDisk) {
            vec![self.cwd.clone().unwrap_or_else(|| "~".to_owned())]
        } else {
            Vec::new()
        }
    }
}

/// The host a pick chose, or none, and every host it did not choose with the
/// reason, in inventory order.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Pick {
    /// The chosen host's inventory name; `None` when no host was admitted.
    pub chosen: Option<String>,
    /// Each host that was not admitted, once, with why.
    pub excluded: Vec<Exclusion>,
}

impl Pick {
    /// The refusal sentence for a pick that admitted nothing, which every
    /// face gives with the code `no_eligible_host`.
    #[must_use]
    pub fn refusal(&self, expression: &str) -> String {
        let reasons = self
            .excluded
            .iter()
            .map(|e| format!("{}: {}", e.host, e.reason))
            .collect::<Vec<_>>()
            .join("; ");
        format!("no host {expression:?} reaches is admitted now, so nothing ran ({reasons})")
    }
}

/// Chooses one host from `hosts`, resolved from `expression`, for a command
/// that runs at `now`.
///
/// In order: a weekday reservation, which the host's exact name
/// overrides; the window, which when closed excludes every host without
/// contacting one; one placement read per remaining host, with telemetry
/// only when the policy or a preference needs it, where an identity
/// mismatch and a host with no free-slot reading are excluded;
/// admission; a free slot. Among the rest [`choose`](crate::schedule::choose)
/// decides as it does for a
/// matrix job: fewest free slots, then `prefer`, then the host name, so the
/// same fleet gives the same answer. `run` takes no slot lease, so the
/// reading is advisory and two picks at once can choose the same host.
pub async fn pick_host(
    client: &JobClient<'_>,
    hosts: &[Host],
    expression: &str,
    options: &PickOptions,
    sampler: Option<&Sampler>,
    now: Timestamp,
) -> Pick {
    let (open, mut excluded) = open_hosts(hosts, expression, options.window.as_ref(), now);
    if open.is_empty() {
        return in_order(hosts, None, excluded);
    }
    let sampler = sampler.filter(|_| options.needs_telemetry());
    if let Some(sampler) = sampler {
        sampler.invalidate();
    }
    let round = Box::pin(placement::read_placement_round(
        client,
        &open,
        sampler,
        &options.disk_paths(),
    ))
    .await;
    excluded.extend(round.refused.iter().map(IdentityRefusal::exclusion));
    excluded.extend(round.unread);
    let (chosen, rest) = choose_one(&round.room, options, expression, sampler.is_some());
    excluded.extend(rest);
    in_order(hosts, chosen, excluded)
}

/// [`pick_host`] on the client clock now, for a face that runs the command
/// at once: the MCP `run` tool and `POST /api/v1/run`.
pub async fn pick_host_now(
    client: &JobClient<'_>,
    hosts: &[Host],
    expression: &str,
    options: &PickOptions,
    sampler: Option<&Sampler>,
) -> Pick {
    Box::pin(pick_host(
        client,
        hosts,
        expression,
        options,
        sampler,
        Timestamp::now(),
    ))
    .await
}

/// The hosts a pick may contact at `now`, and an exclusion for each one a
/// reservation keeps out or, when the window is closed, for every host.
pub(super) fn open_hosts(
    hosts: &[Host],
    expression: &str,
    window: Option<&Window>,
    now: Timestamp,
) -> (Vec<Host>, Vec<Exclusion>) {
    let mut open = Vec::with_capacity(hosts.len());
    let mut excluded = Vec::new();
    for host in hosts {
        match placement::reservation_reason(host, expression, now) {
            Some(reason) => excluded.push(Exclusion {
                host: host.name.clone(),
                reason,
            }),
            None => open.push(host.clone()),
        }
    }
    let closed = window.and_then(|window| match window.contains(now) {
        Ok(true) => None,
        Ok(false) => Some(format!(
            "outside the placement window: {}",
            window
                .verdict(now)
                .unwrap_or_else(|error| error.to_string())
        )),
        Err(error) => Some(format!("invalid window: {error}")),
    });
    if let Some(reason) = closed {
        excluded.extend(open.drain(..).map(|host| Exclusion {
            host: host.name,
            reason: reason.clone(),
        }));
    }
    (open, excluded)
}

/// The choice among the hosts one placement read found, and the reason for
/// each it could not take: admission when the policy is active (every host,
/// when no sampler was attached to read telemetry), then a free slot for a
/// one-slot job. Pure, so recorded candidates exercise it.
pub(super) fn choose_one(
    room: &[Candidate<'_>],
    options: &PickOptions,
    expression: &str,
    sampled: bool,
) -> (Option<String>, Vec<Exclusion>) {
    let mut excluded = Vec::new();
    let admitted = if !options.policy.is_active() {
        room.to_vec()
    } else if sampled {
        let AdmissionResult {
            admitted,
            excluded: rejected,
        } = placement::admit(room, &options.policy, |_| None);
        excluded.extend(rejected);
        admitted
    } else {
        excluded.extend(room.iter().map(|candidate| Exclusion {
            host: candidate.host.name.clone(),
            reason: "no sampler attached".to_owned(),
        }));
        Vec::new()
    };
    let job = PlannedJob {
        index: 0,
        axes: BTreeMap::new(),
        slots: 1,
        require: Vec::new(),
        on: expression.to_owned(),
    };
    excluded.extend(admitted.iter().filter_map(|candidate| {
        placement::no_room(&job, candidate).map(|reason| Exclusion {
            host: candidate.host.name.clone(),
            reason,
        })
    }));
    let chosen =
        super::choose(&job, &admitted, &mut 0, options.prefer).map(|host| host.name.clone());
    (chosen, excluded)
}

/// A [`Pick`] with its exclusions in the order of `hosts`.
fn in_order(hosts: &[Host], chosen: Option<String>, mut excluded: Vec<Exclusion>) -> Pick {
    let position = |name: &str| hosts.iter().position(|host| host.name == name);
    excluded.sort_by_key(|exclusion| position(&exclusion.host));
    Pick { chosen, excluded }
}
