//! Job manifests: the declarative form of a job matrix.
//!
//! A manifest is a TOML document describing *one* command template, a set of
//! parameter axes, and the constraints under which the resulting jobs may be
//! placed. Expanding it yields the cartesian product of the axes — one
//! [`PlannedJob`] per point — which the scheduler then places onto hosts.
//!
//! Two rules run through everything here and are worth stating before the types.
//!
//! **Argv is canonical.** A `command` is an array, each element is one
//! argv item, and a `{param}` renders *within* an element and is never
//! re-split. A parameter value containing a space, a quote, or a `;` therefore
//! cannot become a second argument or a second command, whether it came from a
//! human or — the case this exists for — from an agent. The string form is
//! accepted, but it is an explicit opt-in to the remote shell and `--plan`
//! flags it.
//!
//! **No logic in manifests.** Substitution is the whole language: no
//! conditionals, no arithmetic, no nesting. Anything more belongs in the script
//! the manifest invokes. That restraint, with the argv form, is what makes a
//! manifest safe to render from an untrusted axis value, and what makes
//! `--plan` output exhaustive rather than indicative. The string form
//! substitutes values into shell text verbatim, so a value there is shell
//! syntax; quoting it is the manifest author's job.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};

use serde::{Deserialize, Serialize};

/// Template variables spacedeck supplies for every job, whatever the axes are.
///
/// Kept as one list because it is needed in three places — validation, the
/// error message that names what *was* available, and the reference docs — and
/// three copies would drift.
pub const BUILTIN_VARS: &[&str] = &["job_id", "tag", "host"];

/// The most bytes the `cwd` directories of one manifest may add to a
/// placement read's script, each as its quoted `sd_disk_path` line.
/// The placement read is one command-line argument under
/// [`crate::render::WIRE_ARG_CEILING`]; its tests check that a script carrying
/// this budget, a long state root and every other section still fits.
/// Validation refuses a manifest with a disk policy whose directories exceed
/// it.
pub const DISK_PATHS_BUDGET: usize = 16 * 1024;

/// Additional template variables that only exist inside a gang.
///
/// Declared here rather than in a gang module so that validating a matrix
/// manifest can say "`{rank}` is a gang variable" instead of "unknown
/// variable", which is the difference between a fixable message and a puzzling
/// one.
pub const GANG_VARS: &[&str] = &[
    "gang_id",
    "rank",
    "local_rank",
    "world_size",
    "coord",
    "coord_addr",
    "coord_port",
    "peers",
    "role",
    "bind_port",
];

/// A parsed manifest document.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// The `[manifest]` table: identity, placement and lifecycle.
    pub manifest: ManifestMeta,
    /// The `[matrix]` table: axis name to the list of values it takes.
    ///
    /// Absent or empty means a single job, which is the ordinary way to submit
    /// one long-running command.
    #[serde(default)]
    pub matrix: BTreeMap<String, Vec<AxisValue>>,
    /// The `[job]` table: what every job in the matrix runs.
    pub job: JobSpec,
    /// `[rank.N]` overrides for gang manifests.
    ///
    /// Parsed at this stage so that a gang manifest is a *recognised* document rather
    /// than a syntax error, and rejected by [`Manifest::expand`] with a message
    /// naming the milestone. Silently ignoring these would place a gang's
    /// coordinator as an ordinary matrix job.
    #[serde(default)]
    pub rank: BTreeMap<String, JobSpec>,
}

/// A placement preference: which of two equally free hosts to fill first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Prefer {
    /// The host whose hottest GPU is coolest; `least-loaded` where no GPU
    /// reports a temperature.
    Coolest,
    /// The host with the lowest one-minute load average.
    LeastLoaded,
    /// The host running the fewest jobs, by leased slots.
    FewestJobs,
    /// The host with the most available disk space.
    MostDisk,
}

impl std::fmt::Display for Prefer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Coolest => "coolest",
            Self::LeastLoaded => "least-loaded",
            Self::FewestJobs => "fewest-jobs",
            Self::MostDisk => "most-disk",
        })
    }
}

/// Daily local-time placement window; opening is inclusive, closing exclusive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    /// IANA timezone name, independent of target clocks.
    pub tz: String,
    /// Opening wall-clock time, strictly HH:MM.
    pub open: String,
    /// Closing wall-clock time, strictly HH:MM; an earlier time wraps midnight.
    pub close: String,
}

/// Invalid window configuration or unavailable timezone arithmetic.
#[cfg(feature = "system")]
#[derive(Debug, thiserror::Error)]
#[error("window: {message}")]
pub struct WindowError {
    message: String,
    #[source]
    source: Option<jiff::Error>,
}

#[cfg(feature = "system")]
impl WindowError {
    fn invalid() -> Self {
        Self {
            message: "a timezone and distinct HH:MM open/close times are required".to_owned(),
            source: None,
        }
    }
}

#[cfg(feature = "system")]
impl From<jiff::Error> for WindowError {
    fn from(error: jiff::Error) -> Self {
        Self {
            message: error.to_string(),
            source: Some(error),
        }
    }
}

#[cfg(feature = "system")]
impl Window {
    fn timezone(&self) -> Result<jiff::tz::TimeZone, WindowError> {
        if self.tz.trim().is_empty() {
            return Err(WindowError::invalid());
        }
        Ok(jiff::tz::TimeZone::get(&self.tz)?)
    }

    fn edges(&self) -> Result<(u16, u16), WindowError> {
        let open = wall_minutes(&self.open).ok_or_else(WindowError::invalid)?;
        let close = wall_minutes(&self.close).ok_or_else(WindowError::invalid)?;
        if open == close {
            return Err(WindowError::invalid());
        }
        Ok((open, close))
    }

    /// Whether `now` lies inside this local window, including midnight wraps.
    ///
    /// # Errors
    /// Returns an error for invalid times or an unknown timezone.
    pub fn contains(&self, now: jiff::Timestamp) -> Result<bool, WindowError> {
        let (open, close) = self.edges()?;
        let local = now.to_zoned(self.timezone()?);
        let minute = u16::try_from(local.hour()).map_err(|_| WindowError::invalid())? * 60
            + u16::try_from(local.minute()).map_err(|_| WindowError::invalid())?;
        Ok(if open < close {
            minute >= open && minute < close
        } else {
            minute >= open || minute < close
        })
    }

    /// Next opening at or after `now`, using civil days rather than 24-hour spans.
    ///
    /// Repeated openings use the next occurrence. A skipped opening starts at
    /// the DST transition if the resulting wall time is inside the window;
    /// a wholly skipped window waits until the next civil day.
    ///
    /// # Errors
    /// Returns an error for invalid configuration or out-of-range date arithmetic.
    pub fn next_open(&self, now: jiff::Timestamp) -> Result<jiff::Zoned, WindowError> {
        let (open, _) = self.edges()?;
        let tz = self.timezone()?;
        let mut date = now.to_zoned(tz.clone()).date();
        let hour = i8::try_from(open / 60).map_err(|_| WindowError::invalid())?;
        let minute = i8::try_from(open % 60).map_err(|_| WindowError::invalid())?;
        let mut best = loop {
            let civil = date.at(hour, minute, 0, 0);
            let ambiguous = tz.to_ambiguous_zoned(civil);
            let candidate = [ambiguous.clone().earlier()?, ambiguous.later()?]
                .into_iter()
                .filter(|candidate| candidate.datetime() == civil && candidate.timestamp() >= now)
                .min_by_key(jiff::Zoned::timestamp);
            if let Some(candidate) = candidate {
                break candidate;
            }
            date = date.tomorrow()?;
        };
        // A clock jump can enter a window even when its opening civil time
        // does not exist, or can re-enter one during a repeated hour.
        for transition in tz.following(now) {
            let timestamp = transition.timestamp();
            if timestamp >= best.timestamp() {
                break;
            }
            if self.contains(timestamp)?
                && !self.contains(timestamp.checked_sub(jiff::SignedDuration::from_nanos(1))?)?
            {
                best = timestamp.to_zoned(tz.clone());
                break;
            }
        }
        Ok(best)
    }

    /// Human-readable plan verdict using this window's timezone.
    ///
    /// # Errors
    /// Returns an error for invalid configuration or date arithmetic.
    pub fn verdict(&self, now: jiff::Timestamp) -> Result<String, WindowError> {
        if self.contains(now)? {
            return Ok(format!("open until {}", self.close));
        }
        let local = now.to_zoned(self.timezone()?);
        let next = self.next_open(now)?;
        Ok(format!(
            "closed — {} {}, opens {} ({})",
            self.tz,
            local.strftime("%H:%M"),
            self.open,
            next.strftime("%Y-%m-%dT%H:%M%:z")
        ))
    }
}

/// Admission policy for foreign interactive sessions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unattended {
    /// Required idle age; zero excludes every foreign session.
    pub idle_hours: u32,
}

/// Target telemetry requirements evaluated before selecting a matrix host.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlacementPolicy {
    /// Minimum free space in kibibytes.
    pub min_disk_kib: Option<u64>,
    /// Foreign-session idle requirement.
    pub unattended: Option<Unattended>,
}

impl PlacementPolicy {
    /// Whether admission requires target telemetry.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.min_disk_kib.is_some() || self.unattended.is_some()
    }
}

/// Parses integer bytes with an optional binary K/M/G/T suffix into KiB.
///
/// Rounds fractional KiB up so a disk floor never admits less than requested.
/// Returns `None` for malformed input or byte-count overflow.
#[must_use]
pub fn parse_size_kib(raw: &str) -> Option<u64> {
    let bytes = parse_size_bytes(raw)?;
    Some(bytes / 1024 + u64::from(bytes % 1024 != 0))
}

/// Parses an integer byte count with an optional binary K/M/G/T suffix.
///
/// Returns `None` for malformed input or byte-count overflow.
#[must_use]
pub fn parse_size_bytes(raw: &str) -> Option<u64> {
    let (digits, multiplier) = match raw.as_bytes().last()? {
        b'K' => (raw.strip_suffix('K')?, 1024u64),
        b'M' => (raw.strip_suffix('M')?, 1024u64.pow(2)),
        b'G' => (raw.strip_suffix('G')?, 1024u64.pow(3)),
        b'T' => (raw.strip_suffix('T')?, 1024u64.pow(4)),
        b'0'..=b'9' => (raw, 1),
        _ => return None,
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok()?.checked_mul(multiplier)
}

fn wall_minutes(raw: &str) -> Option<u16> {
    let [h1, h2, b':', m1, m2] = *raw.as_bytes() else {
        return None;
    };
    if ![h1, h2, m1, m2].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let hour = u16::from(h1 - b'0') * 10 + u16::from(h2 - b'0');
    let minute = u16::from(m1 - b'0') * 10 + u16::from(m2 - b'0');
    (hour < 24 && minute < 60).then_some(hour * 60 + minute)
}

/// The `[manifest]` table.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestMeta {
    /// Human name; also the default manifest id.
    pub name: String,
    /// Matrix or gang.
    #[serde(default)]
    pub kind: ManifestKind,
    /// Host-set expression the jobs may be placed on.
    pub on: String,
    /// Tag constraints, as bare names.
    ///
    /// Deliberately *not* `%tag` syntax: `%gpu` selects hosts in a host-set
    /// expression, `require = ["gpu"]` constrains placement inside a manifest.
    /// One spelling for each so a reader can tell which is meant.
    #[serde(default)]
    pub require: Vec<String>,
    /// Slots one job occupies. Zero marks a coordinator-style tenant.
    #[serde(default = "one")]
    pub slots_per_job: u32,
    /// Concurrency cap for this manifest.
    ///
    /// May only *lower* `limits.max_running_per_manifest`; a manifest cannot
    /// raise a blast-radius limit set in the config.
    #[serde(default)]
    pub max_parallel: Option<usize>,
    /// Sync profiles run once before the first job is placed.
    ///
    /// **A hook resolves against the profile's own host set, not this
    /// manifest's `on` and not a `--on` override.** That is deliberate for the
    /// case these exist for — `push-code` sends the same tree to the same
    /// machines whoever is submitting — and it is a surprise the other way
    /// round: `sync_before = ["push-dotfiles"]` on a manifest aimed at one new
    /// host pushes to every host the *profile* names.
    ///
    /// When a transfer has to follow the same hosts the jobs will land on, make
    /// it a step of its own with `sync --on <the same set>` rather than a hook
    /// here. A failing `sync_before` is fatal, because the point of it is that
    /// the jobs run against what was just pushed.
    #[serde(default)]
    pub sync_before: Vec<String>,
    /// Sync profiles run once after the last job reaches a terminal state.
    ///
    /// Resolved against the profile's own host set, as `sync_before` is.
    /// Not fatal: the jobs have run and their results are on the fleet whether
    /// or not collecting them worked.
    #[serde(default)]
    pub sync_after: Vec<String>,
    /// Sync profiles run after each individual job.
    ///
    /// Resolved against the profile's own host set, as `sync_before` is.
    #[serde(default)]
    pub sync_each_after: Vec<String>,
    /// Per-manifest override of the log size cap, in bytes.
    #[serde(default)]
    pub log_cap_bytes: Option<u64>,
    /// How to break a tie between hosts with equal free slots.
    ///
    /// Off by default, never a constraint, and named in `--plan`. With it set
    /// the drain takes one fresh telemetry sample of the candidates per
    /// placement round — the same O(hosts) round trip it already pays for
    /// occupancy — and among the hosts that tie on free slots prefers the one
    /// this names. `coolest` is defined only where a GPU temperature exists;
    /// on a GPU-less host it degrades to `least-loaded`, and `--plan` says so.
    #[serde(default)]
    pub prefer: Option<Prefer>,
    /// Client-local wall-clock placement window in an explicit timezone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<Window>,
    /// Minimum available space at the job `cwd` (HOME when unset; a templated
    /// `cwd` is measured as [`Manifest::placement_disk_paths`] describes) and
    /// at the target state root, in bytes with binary K/M/G/T suffixes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_disk_avail: Option<String>,
    /// Per-payload memory limit, in bytes with binary K/M/G/T suffixes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_max: Option<String>,
    /// Foreign interactive-session admission policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unattended: Option<Unattended>,
    /// Gang worker count.
    #[serde(default)]
    pub workers: Option<u32>,
    /// Gang quorum, Volcano `minAvailable` semantics.
    #[serde(default)]
    pub min_workers: Option<u32>,
    /// Gang placement strategy.
    #[serde(default)]
    pub placement: Option<String>,
    /// The one port rank 0 binds and every peer dials.
    #[serde(default)]
    pub coord_port: Option<u16>,
    /// Base for per-worker listening ports.
    #[serde(default)]
    pub worker_port_base: Option<u16>,
    /// What to do when one gang worker exits.
    #[serde(default)]
    pub on_worker_exit: Option<String>,
}

/// Which kind of document this is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ManifestKind {
    /// A parameter sweep: axes expand to independent jobs.
    #[default]
    Matrix,
    /// A co-scheduled worker set.
    Gang,
}

impl fmt::Display for ManifestKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Matrix => "matrix",
            Self::Gang => "gang",
        })
    }
}

/// The `[job]` table, and the shape of a `[rank.N]` override.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    /// Directory to enter before running. A leading `~` or `~/` names the
    /// target account's home; any other path, `~user` included, is literal.
    #[serde(default)]
    pub cwd: Option<String>,
    /// What to run.
    #[serde(default)]
    pub command: Option<Command>,
    /// Environment for the job.
    ///
    /// Values reach the target as channel data on stdin and land in a mode-0600
    /// file; they never enter the command string, which is world-
    /// readable through `/proc/<pid>/cmdline`.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Job label, itself a template.
    #[serde(default)]
    pub tag: Option<String>,
    /// Per-job slot override.
    #[serde(default)]
    pub slots_per_job: Option<u32>,
    /// Per-job host-set override (used by `[rank.N]`).
    #[serde(default)]
    pub on: Option<String>,
    /// Per-job tag constraints.
    #[serde(default)]
    pub require: Option<Vec<String>>,
}

/// A command, in either of the two accepted forms.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Command {
    /// The canonical form: one element per argv item.
    Argv(Vec<String>),
    /// The opt-in form: handed to the remote shell verbatim.
    ///
    /// Accepted because pipelines and redirections are genuinely useful and
    /// forbidding them would push users to write `sh -c "…"` by hand, which is
    /// the same thing with less visibility. `--plan` marks it.
    Shell(String),
}

impl Command {
    /// Whether this command opts in to the remote shell.
    #[must_use]
    pub fn is_shell(&self) -> bool {
        matches!(self, Self::Shell(_))
    }
}

/// One value on a matrix axis.
///
/// Restricted to scalars: an axis of tables has no rendering, and an axis of
/// arrays would silently split into several argv items.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum AxisValue {
    /// A string value, used verbatim.
    Str(String),
    /// An integer, rendered without a decimal point.
    Int(i64),
    /// A float, rendered by its `Display`.
    Float(f64),
    /// A boolean, rendered as `true` or `false`.
    Bool(bool),
}

impl fmt::Display for AxisValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Str(s) => f.write_str(s),
            Self::Int(i) => write!(f, "{i}"),
            Self::Float(x) => write!(f, "{x}"),
            Self::Bool(b) => write!(f, "{b}"),
        }
    }
}

fn one() -> u32 {
    1
}

impl ManifestMeta {
    fn validate_policy(&self) -> Result<(), ManifestError> {
        for (key, present) in [
            ("window", self.window.is_some()),
            ("min_disk_avail", self.min_disk_avail.is_some()),
            ("unattended", self.unattended.is_some()),
        ] {
            if self.kind == ManifestKind::Gang && present {
                return Err(ManifestError::UnimplementedKey {
                    name: self.name.clone(),
                    key,
                    instead: "placement policies apply to matrix drains only",
                });
            }
        }
        if let Some(window) = &self.window {
            let open = wall_minutes(&window.open);
            let close = wall_minutes(&window.close);
            if window.tz.trim().is_empty() || open.is_none() || close.is_none() || open == close {
                return Err(ManifestError::Parse {
                    message: "window needs a timezone and distinct HH:MM open/close times"
                        .to_owned(),
                });
            }
            #[cfg(feature = "system")]
            window.timezone().map_err(|error| ManifestError::Parse {
                message: error.to_string(),
            })?;
        }
        if self.memory_max.is_some() && self.memory_max_bytes().is_none() {
            return Err(ManifestError::Parse {
                message: "memory_max needs integer bytes with optional K/M/G/T suffix".to_owned(),
            });
        }
        if self.min_disk_avail.is_some() && self.min_disk_kib().is_none() {
            return Err(ManifestError::Parse {
                message: "min_disk_avail needs integer bytes with optional K/M/G/T suffix"
                    .to_owned(),
            });
        }

        Ok(())
    }

    /// Parsed payload memory limit in bytes; validate before scheduling.
    #[must_use]
    pub fn memory_max_bytes(&self) -> Option<u64> {
        self.memory_max.as_deref().and_then(parse_size_bytes)
    }

    /// Parsed minimum free disk space; validate the manifest before scheduling.
    #[must_use]
    pub fn min_disk_kib(&self) -> Option<u64> {
        self.min_disk_avail.as_deref().and_then(parse_size_kib)
    }

    /// Telemetry admission requirements for this manifest.
    #[must_use]
    pub fn policy(&self) -> PlacementPolicy {
        PlacementPolicy {
            min_disk_kib: self.min_disk_kib(),
            unattended: self.unattended.clone(),
        }
    }
}

/// Errors produced while parsing, validating or expanding a manifest.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ManifestError {
    /// The document is not valid TOML, or does not match the schema.
    ///
    /// The message is the parser's own, which names the line.
    #[error("manifest is not valid: {message}")]
    Parse {
        /// The underlying parser message.
        message: String,
    },
    /// A manifest with no `command` anywhere.
    #[error("manifest {name:?} declares no command")]
    NoCommand {
        /// The manifest name.
        name: String,
    },
    /// An axis override naming an axis the manifest does not have.
    ///
    /// Refused rather than added. `--set seeds=3` on a manifest whose axis is
    /// `seed` would otherwise plan the whole five-seed sweep *and* a new
    /// one-point axis nobody asked for — the sweep runs, the results look
    /// plausible, and the narrowing the operator typed did not happen.
    #[error("manifest {name:?} has no axis {axis:?}; its axes are {known}")]
    NoSuchAxis {
        /// The manifest.
        name: String,
        /// The axis that was asked for.
        axis: String,
        /// The axes it does have, comma-separated, or `none`.
        known: String,
    },
    /// A key the schema accepts and nothing acts on.
    ///
    /// Refused rather than ignored. A manifest key that parses and does nothing
    /// is the worst kind of no-op: the run succeeds, the results look fine, and
    /// the thing the key was there to guarantee never happened. `sync_before`
    /// spent its whole life like this — accepted, and pushing no code, so every
    /// sweep that relied on it ran against whatever source was already on the
    /// hosts.
    #[error(
        "manifest {name:?} sets {key}, which is accepted by the schema and not yet acted on: {instead}"
    )]
    UnimplementedKey {
        /// The manifest name.
        name: String,
        /// The offending key.
        key: &'static str,
        /// What to do instead.
        instead: &'static str,
    },
    /// An argv array with no elements.
    #[error("manifest {name:?} has an empty command array")]
    EmptyCommand {
        /// The manifest name.
        name: String,
    },
    /// An axis with no values.
    ///
    /// Refused rather than treated as "skip this axis": a manifest expanding to
    /// zero jobs is a typo every time, and the silent version of this bug looks
    /// like a scheduler that did nothing.
    #[error("matrix axis {axis:?} has no values, so the manifest expands to zero jobs")]
    EmptyAxis {
        /// The offending axis name.
        axis: String,
    },
    /// An axis name that collides with a variable spacedeck supplies.
    #[error("matrix axis {axis:?} collides with the built-in template variable of the same name")]
    ReservedAxis {
        /// The offending axis name.
        axis: String,
    },
    /// A template referred to a variable that does not exist.
    #[error("{context}: unknown template variable {{{variable}}}; available: {available}")]
    UnknownVariable {
        /// Where the reference appeared, e.g. `command[2]`.
        context: String,
        /// The name inside the braces.
        variable: String,
        /// Comma-separated list of names that would have worked.
        available: String,
    },
    /// A brace was opened and not closed, or closed without being opened.
    #[error("{context}: unbalanced brace in template {text:?} (write {{{{ and }}}} for literals)")]
    UnbalancedBrace {
        /// Where the template appeared.
        context: String,
        /// The offending template.
        text: String,
    },
    /// `tag` referred to itself.
    #[error("manifest {name:?}: tag template refers to {{tag}}")]
    SelfReferentialTag {
        /// The manifest name.
        name: String,
    },
    /// An environment variable name that cannot be exported.
    #[error("environment variable name {name:?} is not a portable POSIX name")]
    InvalidEnvName {
        /// The offending name.
        name: String,
    },
    /// The expansion is larger than the configured cap.
    #[error("manifest expands to {jobs} jobs, over the limit of {limit}")]
    TooManyJobs {
        /// The size the matrix would have had.
        jobs: usize,
        /// The configured cap.
        limit: usize,
    },
    /// The directories a disk policy would measure for `cwd` do not fit the
    /// placement read ([`DISK_PATHS_BUDGET`]).
    #[error(
        "manifest {name:?}: the cwd directories its disk policy measures exceed {limit} bytes; render fewer path-valued axes into cwd"
    )]
    DiskPathsTooLarge {
        /// The manifest name.
        name: String,
        /// The budget, [`DISK_PATHS_BUDGET`].
        limit: usize,
    },
    /// A disk policy cannot tell which filesystem a `cwd` lands on, because
    /// it climbs out after a builtin.
    #[error(
        "manifest {name:?}: cwd climbs out of its directory after a builtin variable, whose value is not known before launch, so its disk policy cannot measure where the job runs"
    )]
    CwdClimbsPastBuiltin {
        /// The manifest name.
        name: String,
    },
    /// A gang manifest reached the matrix expander.
    #[error("manifest {name:?} is a gang; gang manifests are not supported here")]
    GangNotSupported {
        /// The manifest name.
        name: String,
    },
    /// A matrix manifest carried gang-only keys.
    #[error("manifest {name:?} is kind = \"matrix\" but sets gang key {key:?}")]
    GangKeyInMatrix {
        /// The manifest name.
        name: String,
        /// The offending key.
        key: String,
    },
}

/// One point of the matrix, before placement.
///
/// Placement is what supplies `{host}` and minting is what supplies `{job_id}`,
/// so a planned job is deliberately *not* renderable on its own — the type
/// makes the ordering a compile-time fact rather than a convention.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedJob {
    /// Position in the expansion, stable across runs of the same manifest.
    pub index: usize,
    /// The axis values at this point.
    pub axes: BTreeMap<String, String>,
    /// Slots this job occupies.
    pub slots: u32,
    /// Tag constraints for placement.
    pub require: Vec<String>,
    /// Host-set expression this job may be placed on.
    pub on: String,
}

/// A job with every template resolved: what actually gets launched.
#[derive(Clone, PartialEq, Eq)]
pub struct RenderedJob {
    /// Working directory, if the manifest set one.
    pub cwd: Option<String>,
    /// The command, still in argv form unless the manifest opted into a shell.
    pub command: RenderedCommand,
    /// Environment, values resolved.
    pub env: BTreeMap<String, String>,
    /// The resolved job label.
    pub tag: Option<String>,
}

/// Prints the environment's names only; launch keeps its values private.
impl fmt::Debug for RenderedJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RenderedJob")
            .field("cwd", &self.cwd)
            .field("command", &self.command)
            .field("env", &self.env.keys().collect::<Vec<_>>())
            .field("tag", &self.tag)
            .finish()
    }
}

/// A resolved command.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RenderedCommand {
    /// Argv, one element per item, ready for POSIX quoting.
    Argv(Vec<String>),
    /// A shell fragment, passed to the remote `sh` verbatim.
    Shell(String),
}

/// A safe, command-only projection of one planned job.
///
/// This type deliberately does not contain the rendered environment, working
/// directory, raw manifest, fingerprint or stored submission material. Matrix
/// previews retain the symbolic `{job_id}` and `{host}` values because neither
/// exists before minting and placement. Gang previews likewise keep
/// admission-dependent rendezvous values symbolic.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobPreview {
    /// Stable matrix position, or the rank's position in a gang preview.
    pub index: usize,
    /// Matrix values at this point. Empty for gang ranks.
    pub axes: BTreeMap<String, String>,
    /// Slots this job or rank occupies.
    pub slots: u32,
    /// Host tags required by this job or rank.
    pub require: Vec<String>,
    /// Gang rank, when this preview belongs to a gang.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<u32>,
    /// The command in its original argv-array or explicit shell-string form.
    pub command: RenderedCommand,
    /// Whether the source command used doubled braces for literal braces.
    #[serde(default, skip_serializing_if = "is_false")]
    pub brace_escapes: bool,
}

impl JobPreview {
    /// Formats the command as a shell-readable human command line.
    ///
    /// Argv elements are quoted only where needed while preserving their
    /// boundaries. Explicit shell commands are already shell fragments and
    /// therefore remain verbatim.
    #[must_use]
    pub fn human_command_line(&self) -> String {
        match &self.command {
            RenderedCommand::Argv(argv) => crate::render::sh_display(argv),
            RenderedCommand::Shell(text) => text.clone(),
        }
    }
}

/// Appends the shared human command-preview lines to an existing plan.
///
/// The command itself is always shown. Brace guidance is emitted only for a
/// source command that used doubled braces, so ordinary plans stay quiet.
pub fn append_command_previews(output: &mut String, previews: &[JobPreview]) {
    if !previews.is_empty() && !output.is_empty() && !output.ends_with('\n') {
        output.push('\n');
    }
    for preview in previews {
        let _ = writeln!(
            output,
            "  [{:>3}] command: {}",
            preview.index,
            preview.human_command_line()
        );
        if preview.brace_escapes {
            let _ = writeln!(
                output,
                "      note: doubled braces render once (`{{{{.ID}}}}` becomes `{{.ID}}`, `{{{{{{{{` becomes `{{{{`)"
            );
        }
    }
}

/// Builds command-only previews for a matrix or a bounded remaining-job subset.
///
/// `planned` is intentionally supplied by the caller rather than expanded
/// here. Resume can therefore preview only its remaining jobs without changing
/// the manifest's expansion cap or touching an inventory.
///
/// # Errors
///
/// Returns [`ManifestError`] when validation or command-only rendering fails.
pub fn preview_matrix(
    manifest: &Manifest,
    planned: &[PlannedJob],
) -> Result<Vec<JobPreview>, ManifestError> {
    // Preview deliberately stays on the command-only side of the launch
    // boundary. The caller normally validated or expanded the manifest
    // already; retain structural, tag, and command checks here while leaving
    // private env values and cwd out of the projection.
    manifest.validate_with_private_fields(false)?;
    if manifest.manifest.kind == ManifestKind::Gang {
        return Err(ManifestError::GangNotSupported {
            name: manifest.manifest.name.clone(),
        });
    }

    planned
        .iter()
        .map(|job| {
            let mut vars = job.axes.clone();
            vars.insert("job_id".to_owned(), "{job_id}".to_owned());
            vars.insert("host".to_owned(), "{host}".to_owned());
            let command = render_command_preview(&manifest.job, &manifest.manifest.name, vars)?;
            Ok(JobPreview {
                index: job.index,
                axes: job.axes.clone(),
                slots: job.slots,
                require: job.require.clone(),
                rank: None,
                command,
                brace_escapes: command_uses_brace_escapes(manifest.job.command.as_ref()),
            })
        })
        .collect()
}

impl Manifest {
    /// The target paths a placement round measures for `min_disk_avail` and
    /// `prefer = "most-disk"`: the job working directory, or HOME
    /// (`~`) when `[job] cwd` is omitted. A templated `cwd` varies per job,
    /// so the directory above its first variable is measured instead
    /// (`~/projects/{repo}` measures `~/src`, `{repo}/x` the login directory
    /// `.`): a value that only descends is taken to stay on its filesystem,
    /// so a mount point or symbolic link below it is not seen. A job whose
    /// rendered `cwd` climbs out of that directory, through a `..`
    /// component that a variable touches or follows or through a variable
    /// that makes the path absolute or a home path, is measured up to the
    /// first variable after its last such component instead. `{dest}/work`
    /// with `dest = ["/scratch", "~/runs"]` measures `/scratch/work` and
    /// `~/runs/work`; `/data/{dest}` with `dest = ["..", "x"]` measures
    /// `/data/..` and `/data`. `[job] tag` stands in for `{tag}`, as it does
    /// when the `cwd` is rendered, and `{{` and `}}` are literal braces. The
    /// placement read adds each host's state root. Empty when neither key is
    /// set, so other manifests pay nothing.
    ///
    /// Validation refuses a `cwd` that climbs out after a builtin, whose
    /// value is not known before launch, and one whose directories exceed
    /// [`DISK_PATHS_BUDGET`]. A manifest that skipped validation is measured
    /// at the directory above its first variable instead.
    #[must_use]
    pub fn placement_disk_paths(&self) -> Vec<String> {
        if !self.measures_disk() {
            return Vec::new();
        }
        let Some(cwd) = self.job.cwd.as_deref() else {
            return vec!["~".to_owned()];
        };
        self.cwd_disk_paths(cwd)
            .unwrap_or_else(|_| vec![self.cwd_template(cwd).base()])
    }

    /// Whether placement measures disk for this manifest: a floor or the
    /// `most-disk` preference.
    fn measures_disk(&self) -> bool {
        self.manifest.min_disk_avail.is_some() || self.manifest.prefer == Some(Prefer::MostDisk)
    }

    /// [`Self::placement_disk_paths`] for a `cwd`. Only the axes before the
    /// last point where the path can climb out are walked, and every
    /// combination is charged its line of the placement read's script,
    /// repeats too, so the walk ends within [`DISK_PATHS_BUDGET`] however
    /// large the matrix.
    fn cwd_disk_paths(&self, cwd: &str) -> Result<Vec<String>, DiskRefusal> {
        let template = self.cwd_template(cwd);
        if !template.complete {
            return Ok(vec![template.base()]);
        }
        let walked = self.climbing_axes(&template);
        if walked.iter().any(|(_, values)| values.is_empty()) {
            return Ok(vec![template.base()]);
        }
        // Every combination of the walked axes, the last varying fastest;
        // with none, the one empty combination.
        let mut paths = BTreeSet::new();
        let mut spent = 0_usize;
        let mut position = vec![0_usize; walked.len()];
        loop {
            let point: BTreeMap<&str, &str> = walked
                .iter()
                .zip(&position)
                .map(|((name, values), &at)| (*name, values[at].as_str()))
                .collect();
            let path = template.measured_directory(&point)?;
            spent += disk_line_bytes(&path);
            if spent > DISK_PATHS_BUDGET {
                return Err(DiskRefusal::OverBudget);
            }
            paths.insert(path);
            let mut digit = walked.len();
            loop {
                if digit == 0 {
                    return Ok(paths.into_iter().collect());
                }
                digit -= 1;
                position[digit] += 1;
                if position[digit] < walked[digit].1.len() {
                    break;
                }
                position[digit] = 0;
            }
        }
    }

    /// The `cwd` template split at its variables, with the `[job] tag`
    /// template in place of `{tag}`: a job's tag is rendered from it, and
    /// then substituted into the `cwd` like any other value.
    fn cwd_template(&self, cwd: &str) -> CwdTemplate {
        let (cwd_literals, cwd_names, mut complete) = split_template(cwd);
        let tag = self.job.tag.as_deref().map(split_template);
        let mut literals = vec![cwd_literals[0].clone()];
        let mut names = Vec::new();
        for (name, literal) in cwd_names.iter().zip(&cwd_literals[1..]) {
            match &tag {
                Some((tag_literals, tag_names, tag_complete)) if name == "tag" => {
                    complete &= *tag_complete;
                    if let Some(last) = literals.last_mut() {
                        last.push_str(&tag_literals[0]);
                    }
                    for (tag_name, tag_literal) in tag_names.iter().zip(&tag_literals[1..]) {
                        names.push(tag_name.clone());
                        literals.push(tag_literal.clone());
                    }
                    if let Some(last) = literals.last_mut() {
                        last.push_str(literal);
                    }
                }
                _ => {
                    names.push(name.clone());
                    literals.push(literal.clone());
                }
            }
        }
        CwdTemplate {
            literals,
            names,
            complete,
        }
    }

    /// The matrix axes a placement round walks for a `cwd`'s disk paths:
    /// every axis named before the last point where the path can climb out
    /// of the directory above its first variable. That is the last variable
    /// with a value that does not only descend ([`descends_only`]), the
    /// first variable when the path opens with `~` and no `/` before it (it
    /// names whose home the path starts in), or a literal `..` component
    /// after a variable. A builtin descends only: `job_id` is `sd-` and a
    /// ULID, the inventory refuses a `host` name that is not one plain path
    /// component, and `tag` falls back to `job_id` when `[job] tag` is
    /// unset.
    fn climbing_axes(&self, template: &CwdTemplate) -> Vec<(&str, Vec<String>)> {
        let names = &template.names;
        let head = &template.literals[0];
        let mut reach =
            usize::from(!names.is_empty() && head.starts_with('~') && !head.contains('/'));
        // Each axis is judged once however often the `cwd` names it.
        let mut descending: BTreeMap<&str, bool> = BTreeMap::new();
        for (at, name) in names.iter().enumerate() {
            let descends = *descending.entry(name.as_str()).or_insert_with(|| {
                self.matrix.get(name).is_none_or(|values| {
                    values.iter().all(|value| descends_only(&value.to_string()))
                })
            });
            if !descends || climbs(&template.literals[at + 1], at + 1 == names.len()) {
                reach = at + 1;
            }
        }
        let mut seen = BTreeSet::new();
        names[..reach]
            .iter()
            .filter_map(|name| self.matrix.get_key_value(name))
            .filter(|(name, _)| seen.insert(name.as_str()))
            .map(|(name, values)| {
                (
                    name.as_str(),
                    values.iter().map(ToString::to_string).collect(),
                )
            })
            .collect()
    }

    /// Parses a manifest from TOML.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Parse`] when the document does not match the
    /// schema. `deny_unknown_fields` is deliberate: a misspelled key in a
    /// manifest that silently does nothing is the failure mode that costs a
    /// whole sweep.
    pub fn from_toml(text: &str) -> Result<Self, ManifestError> {
        toml::from_str(text).map_err(|e| ManifestError::Parse {
            message: e.to_string(),
        })
    }

    /// Computes the fingerprint of this effective manifest.
    ///
    /// TOML serialization is deterministic for the ordered maps used by the
    /// manifest, so the same parsed and overridden document has one identity
    /// across submit faces. The fingerprint is metadata only; callers include
    /// effective scheduler options with [`crate::token::fingerprint_fields`]
    /// when those options are part of replay identity.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Parse`] if the manifest cannot be serialized.
    pub fn effective_fingerprint(&self) -> Result<String, ManifestError> {
        let canonical = toml::to_string(self).map_err(|e| ManifestError::Parse {
            message: format!("could not serialize manifest for fingerprint: {e}"),
        })?;
        Ok(crate::token::fingerprint(canonical.as_bytes()))
    }

    /// Checks everything that can be checked without an inventory.
    ///
    /// Called by [`Self::expand`], and separately by `submit --plan` so a
    /// manifest can be criticised before any host is contacted.
    ///
    /// # Errors
    ///
    /// Any of the schema-level [`ManifestError`] variants.
    pub fn validate(&self) -> Result<(), ManifestError> {
        self.validate_with_private_fields(true)
    }

    /// Validates manifest fields shared by launch and command preview.
    ///
    /// When `validate_private_fields` is false, environment values and cwd are
    /// intentionally skipped: neither belongs in a command-only preview, and
    /// private values must not become preview diagnostics.
    fn validate_with_private_fields(
        &self,
        validate_private_fields: bool,
    ) -> Result<(), ManifestError> {
        let name = &self.manifest.name;

        if self.manifest.kind == ManifestKind::Matrix {
            for (key, present) in [
                ("workers", self.manifest.workers.is_some()),
                ("min_workers", self.manifest.min_workers.is_some()),
                ("coord_port", self.manifest.coord_port.is_some()),
                ("worker_port_base", self.manifest.worker_port_base.is_some()),
                ("on_worker_exit", self.manifest.on_worker_exit.is_some()),
                ("placement", self.manifest.placement.is_some()),
                ("rank", !self.rank.is_empty()),
            ] {
                if present {
                    return Err(ManifestError::GangKeyInMatrix {
                        name: name.clone(),
                        key: key.to_owned(),
                    });
                }
            }
        }

        // A gang places every rank at once by its `placement` strategy; the
        // drain-round tie-break `prefer` names never runs for one, and a key
        // that is accepted and then ignored reads as honoured.
        if self.manifest.kind == ManifestKind::Gang && self.manifest.prefer.is_some() {
            return Err(ManifestError::UnimplementedKey {
                name: name.clone(),
                key: "prefer",
                instead: "gangs choose hosts by placement (spread or pack); prefer breaks ties between matrix jobs only",
            });
        }

        self.manifest.validate_policy()?;

        // `sync_before` and `sync_after` are run by the submit path. This one
        // is not: "after each job" needs a hook inside the drain loop that does
        // not exist, and accepting the key meanwhile would repeat exactly the
        // mistake the other two made.
        if !self.manifest.sync_each_after.is_empty() {
            return Err(ManifestError::UnimplementedKey {
                name: name.clone(),
                key: "sync_each_after",
                instead: "use sync_after, which runs once when the last job finishes",
            });
        }

        let command = self
            .job
            .command
            .as_ref()
            .ok_or_else(|| ManifestError::NoCommand { name: name.clone() })?;
        if let Command::Argv(argv) = command
            && argv.is_empty()
        {
            return Err(ManifestError::EmptyCommand { name: name.clone() });
        }

        for (axis, values) in &self.matrix {
            if values.is_empty() {
                return Err(ManifestError::EmptyAxis { axis: axis.clone() });
            }
            if BUILTIN_VARS.contains(&axis.as_str()) || GANG_VARS.contains(&axis.as_str()) {
                return Err(ManifestError::ReservedAxis { axis: axis.clone() });
            }
        }

        // Rank overrides merge into the base job, so their names reach the
        // same `export` and must pass the same check before admission.
        let rank_env = self.rank.values().flat_map(|spec| spec.env.keys());
        for name in self.job.env.keys().chain(rank_env) {
            if !is_portable_env_name(name) {
                return Err(ManifestError::InvalidEnvName { name: name.clone() });
            }
        }

        // The tag is rendered before the command, because the command may use
        // `{tag}`. A tag that uses `{tag}` therefore has nothing to resolve
        // against, and rejecting it here is clearer than resolving it to the
        // empty string.
        if let Some(tag) = &self.job.tag {
            if references(tag, "tag") {
                return Err(ManifestError::SelfReferentialTag { name: name.clone() });
            }
            check_template(tag, "tag", &self.tag_vocabulary())?;
        }

        let vocabulary = self.vocabulary();
        match command {
            Command::Argv(argv) => {
                for (i, element) in argv.iter().enumerate() {
                    check_template(element, &format!("command[{i}]"), &vocabulary)?;
                }
            }
            Command::Shell(text) => check_template(text, "command", &vocabulary)?,
        }
        if validate_private_fields {
            if let Some(cwd) = &self.job.cwd {
                check_template(cwd, "cwd", &vocabulary)?;
                if self.measures_disk() {
                    match self.cwd_disk_paths(cwd) {
                        Ok(_) => {}
                        Err(DiskRefusal::OverBudget) => {
                            return Err(ManifestError::DiskPathsTooLarge {
                                name: name.clone(),
                                limit: DISK_PATHS_BUDGET,
                            });
                        }
                        Err(DiskRefusal::PastBuiltin) => {
                            return Err(ManifestError::CwdClimbsPastBuiltin { name: name.clone() });
                        }
                    }
                }
            }
            for (key, value) in &self.job.env {
                check_private_template(value, &format!("env.{key}"), &vocabulary)?;
            }
        }
        self.validate_rank_templates(&vocabulary, validate_private_fields)
    }

    /// Checks the templates `[rank.*]` overrides carry.
    ///
    /// An override merges into the base job and renders with the same
    /// variables, so a variable only a rank uses must fail here, before any
    /// claim, rather than at launch.
    fn validate_rank_templates(
        &self,
        vocabulary: &BTreeSet<String>,
        validate_private_fields: bool,
    ) -> Result<(), ManifestError> {
        let name = &self.manifest.name;
        for (key, spec) in &self.rank {
            let context = |field: &str| format!("rank.{key}.{field}");
            if let Some(tag) = &spec.tag {
                if references(tag, "tag") {
                    return Err(ManifestError::SelfReferentialTag { name: name.clone() });
                }
                check_template(tag, &context("tag"), &self.tag_vocabulary())?;
            }
            match &spec.command {
                Some(Command::Argv(argv)) if argv.is_empty() => {
                    return Err(ManifestError::EmptyCommand { name: name.clone() });
                }
                Some(Command::Argv(argv)) => {
                    for (i, element) in argv.iter().enumerate() {
                        check_template(element, &context(&format!("command[{i}]")), vocabulary)?;
                    }
                }
                Some(Command::Shell(text)) => {
                    check_template(text, &context("command"), vocabulary)?;
                }
                None => {}
            }
            if validate_private_fields {
                if let Some(cwd) = &spec.cwd {
                    check_template(cwd, &context("cwd"), vocabulary)?;
                }
                for (env_key, value) in &spec.env {
                    check_private_template(value, &context(&format!("env.{env_key}")), vocabulary)?;
                }
            }
        }
        Ok(())
    }

    /// Every template variable a `command`, `cwd` or `env` value may use.
    fn vocabulary(&self) -> BTreeSet<String> {
        let mut set: BTreeSet<String> = BUILTIN_VARS.iter().map(|s| (*s).to_owned()).collect();
        set.extend(self.matrix.keys().cloned());
        // A gang's rendezvous facts are only variables inside a gang, which is
        // what lets a matrix manifest say "`{rank}` is a gang variable" rather
        // than the less useful "unknown variable".
        if self.manifest.kind == ManifestKind::Gang {
            set.extend(GANG_VARS.iter().map(|s| (*s).to_owned()));
            // Launch supplies `{bind_port}` only from `worker_port_base`;
            // accepting it without one deferred the refusal to launch.
            if self.manifest.worker_port_base.is_none() {
                set.remove("bind_port");
            }
        }
        set
    }

    /// Every variable the `tag` template may use.
    ///
    /// `{tag}` is excluded — it is what this template produces.
    fn tag_vocabulary(&self) -> BTreeSet<String> {
        let mut set = self.vocabulary();
        set.remove("tag");
        set
    }

    /// The number of jobs this manifest expands to.
    ///
    /// Cheap, and computed without building the product, so `submit` can refuse
    /// an accidental hundred-thousand-job sweep before allocating it.
    #[must_use]
    pub fn job_count(&self) -> usize {
        self.matrix
            .values()
            .map(Vec::len)
            .try_fold(1usize, usize::checked_mul)
            .unwrap_or(usize::MAX)
    }

    /// Narrows or replaces one matrix axis, as `submit --set seed=3` does.
    ///
    /// "5 seeds x 3 algorithms", then "seed 3 again", without editing the
    /// file: the second run is the same manifest with one axis narrowed, and
    /// the manifest is the record of what ran. Axes only — `--on`
    /// already moves placement, and everything else a manifest says is the
    /// manifest's.
    ///
    /// # Errors
    ///
    /// [`ManifestError::NoSuchAxis`] for an axis this manifest does not have,
    /// and [`ManifestError::EmptyAxis`] for an override with no values.
    pub fn set_axis(&mut self, axis: &str, values: Vec<AxisValue>) -> Result<(), ManifestError> {
        if values.is_empty() {
            return Err(ManifestError::EmptyAxis {
                axis: axis.to_owned(),
            });
        }
        let Some(existing) = self.matrix.get_mut(axis) else {
            let known = if self.matrix.is_empty() {
                "none".to_owned()
            } else {
                self.matrix.keys().cloned().collect::<Vec<_>>().join(", ")
            };
            return Err(ManifestError::NoSuchAxis {
                name: self.manifest.name.clone(),
                axis: axis.to_owned(),
                known,
            });
        };
        *existing = values;
        Ok(())
    }

    /// Expands the matrix into one [`PlannedJob`] per point.
    ///
    /// The order is deterministic and documented, because `--plan` output and
    /// job indices have to mean the same thing on two different machines: axes
    /// are taken in sorted name order, and the last axis varies fastest, like
    /// an odometer.
    ///
    /// # Errors
    ///
    /// Everything [`Self::validate`] returns, plus
    /// [`ManifestError::TooManyJobs`] when the product exceeds `limit`, and
    /// [`ManifestError::GangNotSupported`] for a gang manifest.
    pub fn expand(&self, limit: usize) -> Result<Vec<PlannedJob>, ManifestError> {
        self.validate()?;
        if self.manifest.kind == ManifestKind::Gang {
            return Err(ManifestError::GangNotSupported {
                name: self.manifest.name.clone(),
            });
        }
        let count = self.job_count();
        if count > limit {
            return Err(ManifestError::TooManyJobs { jobs: count, limit });
        }

        let slots = self
            .job
            .slots_per_job
            .unwrap_or(self.manifest.slots_per_job);
        let require = self
            .job
            .require
            .clone()
            .unwrap_or_else(|| self.manifest.require.clone());
        let on = self
            .job
            .on
            .clone()
            .unwrap_or_else(|| self.manifest.on.clone());

        // Sorted-name order comes free from `BTreeMap`, which is the reason the
        // axes are held in one.
        let axes: Vec<(&String, &Vec<AxisValue>)> = self.matrix.iter().collect();
        let mut out = Vec::with_capacity(count);
        for index in 0..count {
            let mut remainder = index;
            let mut point = BTreeMap::new();
            // Walking the axes in reverse makes the last one vary fastest.
            for (name, values) in axes.iter().rev() {
                let len = values.len();
                let position = remainder % len;
                remainder /= len;
                point.insert((*name).clone(), values[position].to_string());
            }
            out.push(PlannedJob {
                index,
                axes: point,
                slots,
                require: require.clone(),
                on: on.clone(),
            });
        }
        Ok(out)
    }
}

impl PlannedJob {
    /// Resolves every template in the manifest against this point.
    ///
    /// `job_id` and `host` are the two facts that do not exist until the job is
    /// minted and placed, which is why they arrive here rather than in
    /// [`Manifest::expand`].
    ///
    /// # Errors
    ///
    /// [`ManifestError::UnknownVariable`] or [`ManifestError::UnbalancedBrace`]
    /// if a template is bad — though [`Manifest::validate`] has normally caught
    /// those already, so reaching one here means the manifest changed underfoot.
    pub fn render(
        &self,
        manifest: &Manifest,
        job_id: &str,
        host: &str,
    ) -> Result<RenderedJob, ManifestError> {
        let mut vars: BTreeMap<String, String> = self.axes.clone();
        vars.insert("job_id".to_owned(), job_id.to_owned());
        vars.insert("host".to_owned(), host.to_owned());
        render_job(&manifest.job, &manifest.manifest.name, vars)
    }
}

/// Resolves one job specification against a variable set.
///
/// Shared by the matrix path and the gang path, which differ only in what they
/// put in `vars` — axis values on one side, rendezvous facts on the other. One
/// renderer means a template accepted by `--plan` cannot be rejected at launch
/// by a second, subtly different one.
///
/// # Errors
///
/// [`ManifestError::UnknownVariable`], [`ManifestError::UnbalancedBrace`] or
/// [`ManifestError::NoCommand`].
pub fn render_job(
    spec: &JobSpec,
    manifest_name: &str,
    mut vars: BTreeMap<String, String>,
) -> Result<RenderedJob, ManifestError> {
    let tag = resolve_tag(spec, &mut vars)?;
    let command = render_command(spec, manifest_name, &vars)?;

    let cwd = spec
        .cwd
        .as_ref()
        .map(|c| substitute(c, "cwd", &vars))
        .transpose()?;

    let mut env = BTreeMap::new();
    for (key, value) in &spec.env {
        env.insert(
            key.clone(),
            substitute_private(value, &format!("env.{key}"), &vars)?,
        );
    }

    Ok(RenderedJob {
        cwd,
        command,
        env,
        tag,
    })
}

/// Resolves the tag before the command so `{tag}` can name the job itself.
fn resolve_tag(
    spec: &JobSpec,
    vars: &mut BTreeMap<String, String>,
) -> Result<Option<String>, ManifestError> {
    if let Some(template) = &spec.tag {
        let rendered = substitute(template, "tag", vars)?;
        vars.insert("tag".to_owned(), rendered.clone());
        Ok(Some(rendered))
    } else {
        // A specification with no tag still has to answer `{tag}`, because a
        // command may reference it. A symbolic job id remains symbolic in a
        // preview because substitution is deliberately one-pass.
        let fallback = vars.get("job_id").cloned().unwrap_or_default();
        vars.insert("tag".to_owned(), fallback);
        Ok(None)
    }
}

/// Renders only a command, keeping environment and cwd private to launch.
fn render_command(
    spec: &JobSpec,
    manifest_name: &str,
    vars: &BTreeMap<String, String>,
) -> Result<RenderedCommand, ManifestError> {
    match spec.command.as_ref() {
        Some(Command::Argv(argv)) => Ok(RenderedCommand::Argv(
            argv.iter()
                .enumerate()
                .map(|(i, element)| substitute(element, &format!("command[{i}]"), vars))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        Some(Command::Shell(text)) => {
            Ok(RenderedCommand::Shell(substitute(text, "command", vars)?))
        }
        None => Err(ManifestError::NoCommand {
            name: manifest_name.to_owned(),
        }),
    }
}

/// Renders the command after resolving a private tag, without rendering env.
pub(crate) fn render_command_preview(
    spec: &JobSpec,
    manifest_name: &str,
    mut vars: BTreeMap<String, String>,
) -> Result<RenderedCommand, ManifestError> {
    resolve_tag(spec, &mut vars)?;
    render_command(spec, manifest_name, &vars)
}

/// Whether the source command contains an escaped literal brace pair.
pub(crate) fn command_uses_brace_escapes(command: Option<&Command>) -> bool {
    match command {
        Some(Command::Argv(argv)) => argv
            .iter()
            .any(|arg| arg.contains("{{") || arg.contains("}}")),
        Some(Command::Shell(text)) => text.contains("{{") || text.contains("}}"),
        None => false,
    }
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
}

/// Whether `name` is a portable environment variable name.
fn is_portable_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Whether `text` contains a `{variable}` reference to `name`.
fn references(text: &str, name: &str) -> bool {
    let mut vars = Vec::new();
    let _ = scan(text, |var| {
        vars.push(var.to_owned());
    });
    vars.iter().any(|v| v == name)
}

/// Validates a template without needing values for its variables.
fn check_template(
    text: &str,
    context: &str,
    vocabulary: &BTreeSet<String>,
) -> Result<(), ManifestError> {
    check_template_with_redaction(text, context, vocabulary, false)
}

/// Validates a private template without copying its value into an error.
fn check_private_template(
    text: &str,
    context: &str,
    vocabulary: &BTreeSet<String>,
) -> Result<(), ManifestError> {
    check_template_with_redaction(text, context, vocabulary, true)
}

fn check_template_with_redaction(
    text: &str,
    context: &str,
    vocabulary: &BTreeSet<String>,
    redact: bool,
) -> Result<(), ManifestError> {
    let mut unknown = None;
    scan(text, |var| {
        if unknown.is_none() && !vocabulary.contains(var) {
            unknown = Some(var.to_owned());
        }
    })
    .map_err(|()| ManifestError::UnbalancedBrace {
        context: context.to_owned(),
        text: if redact {
            "<redacted>".to_owned()
        } else {
            text.to_owned()
        },
    })?;
    if let Some(variable) = unknown {
        let available = if variable == "bind_port" && vocabulary.contains("rank") {
            format!(
                "{} (note: {{bind_port}} needs worker_port_base)",
                joined(vocabulary)
            )
        } else if GANG_VARS.contains(&variable.as_str()) {
            format!(
                "{} (note: {{{variable}}} is a gang variable and needs kind = \"gang\")",
                joined(vocabulary)
            )
        } else {
            joined(vocabulary)
        };
        return Err(ManifestError::UnknownVariable {
            context: context.to_owned(),
            variable: if redact {
                "<redacted>".to_owned()
            } else {
                variable
            },
            available,
        });
    }
    Ok(())
}

fn joined(vocabulary: &BTreeSet<String>) -> String {
    vocabulary
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Whether a matrix value only descends from the directory above the
/// variable it fills, wherever it stands: not empty, not absolute or a home
/// path, and with a character other than `.` in every component, so no
/// component it touches can be `..`.
fn descends_only(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with(['/', '~'])
        && value.split('/').all(|part| part.chars().any(|c| c != '.'))
}

/// Whether literal text after a variable has a `..` component of its own:
/// one after a `/`, ended by another `/` or by the end of the template
/// (`ends`). Text before its first `/` joins the variable's value.
fn climbs(literal: &str, ends: bool) -> bool {
    let parts: Vec<&str> = literal.split('/').skip(1).collect();
    parts
        .iter()
        .enumerate()
        .any(|(at, part)| *part == ".." && (at + 1 < parts.len() || ends))
}

/// Why a manifest's disk paths cannot be measured.
#[derive(Debug)]
enum DiskRefusal {
    /// The directories exceed [`DISK_PATHS_BUDGET`].
    OverBudget,
    /// The path climbs out after a builtin, whose value is not known before
    /// launch.
    PastBuiltin,
}

/// How many bytes a disk path adds to the placement read's script: its
/// `sd_disk_path` line, quoted.
pub(crate) fn disk_line_bytes(path: &str) -> usize {
    "sd_disk_path ".len() + crate::render::sh_quote(path).len() + 1
}

/// A job `cwd` split at its variables for placement's disk paths.
struct CwdTemplate {
    /// The literal text before each variable and after the last.
    literals: Vec<String>,
    /// The variables, in order.
    names: Vec<String>,
    /// Whether the template parsed; validation refuses one that does not.
    complete: bool,
}

impl CwdTemplate {
    /// The directory above the first variable (`.`, the login directory,
    /// when that is the first component), or the whole path when there is
    /// none. A template that did not parse is cut at the fault.
    fn base(&self) -> String {
        let head = &self.literals[0];
        if self.names.is_empty() && self.complete {
            head.clone()
        } else {
            directory_before(head, head.len())
        }
    }

    /// The directory a placement round measures for one combination of the
    /// walked axes: the `cwd` rendered with `point`, cut at the first
    /// variable after the last component where it climbs out of the
    /// directory above its first variable, or at the first variable when it
    /// never does. A component climbs out when it is `..` and a variable
    /// touches it or comes before it, and the first component does when a
    /// variable touches it and the path is absolute or a home path.
    /// Variables outside `point` render as a plain stand-in; a climb after a
    /// builtin is refused, because its value is not known before launch.
    fn measured_directory(&self, point: &BTreeMap<&str, &str>) -> Result<String, DiskRefusal> {
        // The rendered path, and the byte span each variable fills with
        // whether its value is known.
        let mut out = String::new();
        let mut spans = Vec::with_capacity(self.names.len());
        for (name, literal) in self.names.iter().zip(&self.literals) {
            out.push_str(literal);
            let start = out.len();
            let value = point.get(name.as_str()).copied();
            out.push_str(value.unwrap_or("_"));
            spans.push((start, out.len(), value.is_some()));
        }
        if let Some(tail) = self.literals.last() {
            out.push_str(tail);
        }
        let first = spans.first().map(|&(start, _, _)| start);
        // The end of the last component where the path climbs out. Spans and
        // components both run left to right, so one cursor finds the first
        // span that can still touch each component.
        let mut climb = None;
        let mut cursor = 0;
        let mut start = 0;
        for (index, part) in out.split('/').enumerate() {
            let end = start + part.len();
            while spans
                .get(cursor)
                .is_some_and(|&(_, span_end, _)| span_end < start)
            {
                cursor += 1;
            }
            let touched = spans
                .get(cursor)
                .is_some_and(|&(span_start, _, _)| span_start <= end);
            let up = part == ".." && (touched || first.is_some_and(|first| start > first));
            let rooted = index == 0 && touched && out.starts_with(['/', '~']);
            if up || rooted {
                climb = Some(end);
            }
            start = end + 1;
        }
        let cut = match climb {
            None => first,
            Some(climb) => {
                if spans
                    .iter()
                    .any(|&(span_start, _, known)| !known && span_start <= climb)
                {
                    return Err(DiskRefusal::PastBuiltin);
                }
                spans
                    .iter()
                    .map(|&(span_start, _, _)| span_start)
                    .find(|&span_start| span_start > climb)
            }
        };
        Ok(match cut {
            Some(cut) => directory_before(&out, cut),
            None => out,
        })
    }
}

/// A template's literal text before each variable and after the last, its
/// variables, and whether it parsed, read by [`render`], the one template
/// parser.
fn split_template(template: &str) -> (Vec<String>, Vec<String>, bool) {
    let mut literals = Vec::new();
    let mut names = Vec::new();
    let mut sink = String::new();
    let complete = render(template, &mut sink, |name, sink| {
        literals.push(std::mem::take(sink));
        names.push(name.to_owned());
        Ok(())
    })
    .is_ok();
    literals.push(sink);
    (literals, names, complete)
}

/// The directory holding byte `cut` of `path`: `/` at the root, `.` (the
/// login directory) in the first component.
fn directory_before(path: &str, cut: usize) -> String {
    match path[..cut].rfind('/') {
        Some(0) => "/".to_owned(),
        Some(slash) => path[..slash].to_owned(),
        None => ".".to_owned(),
    }
}

/// Replaces every `{variable}` in `text` with its value.
///
/// `{{` and `}}` produce literal braces, which is what lets a command carry
/// JSON or a Python format string without the manifest layer eating it.
fn substitute(
    text: &str,
    context: &str,
    vars: &BTreeMap<String, String>,
) -> Result<String, ManifestError> {
    substitute_with_redaction(text, context, vars, false)
}

/// Resolves a private template without copying its value into an error.
fn substitute_private(
    text: &str,
    context: &str,
    vars: &BTreeMap<String, String>,
) -> Result<String, ManifestError> {
    substitute_with_redaction(text, context, vars, true)
}

fn substitute_with_redaction(
    text: &str,
    context: &str,
    vars: &BTreeMap<String, String>,
    redact: bool,
) -> Result<String, ManifestError> {
    let mut out = String::with_capacity(text.len());
    let mut unknown = None;
    let result = render(text, &mut out, |var, sink| {
        match vars.get(var) {
            Some(value) => sink.push_str(value),
            None => {
                if unknown.is_none() {
                    unknown = Some(var.to_owned());
                }
            }
        }
        Ok(())
    });
    result.map_err(|()| ManifestError::UnbalancedBrace {
        context: context.to_owned(),
        text: if redact {
            "<redacted>".to_owned()
        } else {
            text.to_owned()
        },
    })?;
    if let Some(variable) = unknown {
        let available = vars
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        return Err(ManifestError::UnknownVariable {
            context: context.to_owned(),
            variable: if redact {
                "<redacted>".to_owned()
            } else {
                variable
            },
            available,
        });
    }
    Ok(out)
}

/// Walks a template, reporting each variable reference.
///
/// Returns `Err(())` on an unbalanced brace. The one parser is shared by
/// validation and rendering so that a template accepted by `--plan` cannot be
/// rejected at launch by a second, subtly different reader.
fn scan(text: &str, mut on_var: impl FnMut(&str)) -> Result<(), ()> {
    let mut sink = String::new();
    render(text, &mut sink, |var, _| {
        on_var(var);
        Ok(())
    })
}

/// The template parser.
///
/// Deliberately tiny: literal text, `{{`/`}}` escapes, and `{name}` references.
/// No format specifiers, no nesting, no expressions — see the module header.
fn render(
    text: &str,
    out: &mut String,
    mut on_var: impl FnMut(&str, &mut String) -> Result<(), ()>,
) -> Result<(), ()> {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'{' => {
                if bytes.get(i + 1) == Some(&b'{') {
                    out.push('{');
                    i += 2;
                    continue;
                }
                let start = i + 1;
                let end = text[start..].find('}').map(|o| start + o).ok_or(())?;
                let name = &text[start..end];
                // A brace-delimited run containing another brace is not a
                // variable; treating it as one would make `{a{b}` render
                // half-silently.
                if name.is_empty() || name.contains('{') {
                    return Err(());
                }
                on_var(name, out)?;
                i = end + 1;
            }
            b'}' => {
                if bytes.get(i + 1) == Some(&b'}') {
                    out.push('}');
                    i += 2;
                    continue;
                }
                return Err(());
            }
            _ => {
                // Push whole UTF-8 characters, never bytes: a multi-byte
                // character split here would produce invalid UTF-8 in a job's
                // arguments, which is a corruption bug that only shows up on
                // non-ASCII paths.
                let ch = text[i..].chars().next().ok_or(())?;
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    const SWEEP: &str = r#"
[manifest]
name = "ppo-sweep"
on = "@queues"
require = ["gpu"]
slots_per_job = 1

[matrix]
seed = [0, 1, 2]
algo = ["ppo", "sac"]

[job]
cwd = "~/ws/example"
command = ["scripts/train.sh", "--algo", "{algo}", "--seed", "{seed}"]
tag = "{algo}-s{seed}"
"#;

    fn sweep() -> Manifest {
        Manifest::from_toml(SWEEP).unwrap()
    }

    #[test]
    fn a_sweep_expands_to_the_product_of_its_axes() {
        let jobs = sweep().expand(256).unwrap();
        assert_eq!(jobs.len(), 6);
    }

    #[test]
    fn expansion_order_is_stable_and_the_last_axis_varies_fastest() {
        // Axes sort by name, so `algo` is first and `seed` last; `seed` is
        // therefore the one that changes between neighbouring jobs. This is the
        // property `--plan` output and job indices both depend on.
        let jobs = sweep().expand(256).unwrap();
        let points: Vec<String> = jobs
            .iter()
            .map(|j| format!("{}/{}", j.axes["algo"], j.axes["seed"]))
            .collect();
        assert_eq!(
            points,
            vec!["ppo/0", "ppo/1", "ppo/2", "sac/0", "sac/1", "sac/2"]
        );
    }

    #[test]
    fn rendering_substitutes_axes_builtins_and_the_tag() {
        let manifest = sweep();
        let jobs = manifest.expand(256).unwrap();
        let rendered = jobs[4].render(&manifest, "sd-01JTEST", "queue3").unwrap();
        assert_eq!(rendered.tag.as_deref(), Some("sac-s1"));
        let RenderedCommand::Argv(argv) = rendered.command else {
            panic!("expected argv");
        };
        assert_eq!(
            argv,
            vec!["scripts/train.sh", "--algo", "sac", "--seed", "1"]
        );
    }

    #[test]
    fn a_preference_parses_by_its_kebab_name_and_is_off_by_default() {
        assert_eq!(sweep().manifest.prefer, None);
        let text = r#"
[manifest]
name = "n"
on = "edge"
prefer = "least-loaded"
[job]
command = ["true"]
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        assert_eq!(manifest.manifest.prefer, Some(Prefer::LeastLoaded));
        assert_eq!(Prefer::Coolest.to_string(), "coolest");
        assert!(Manifest::from_toml(&text.replace("least-loaded", "hottest")).is_err());
    }

    #[test]
    fn a_tag_is_available_to_the_command_that_follows_it() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
seed = [7]
[job]
command = ["run", "--out", "runs/{tag}", "--id", "{job_id}", "--host", "{host}"]
tag = "s{seed}"
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let jobs = manifest.expand(256).unwrap();
        let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
        let RenderedCommand::Argv(argv) = rendered.command else {
            panic!("expected argv");
        };
        assert_eq!(argv[2], "runs/s7");
        assert_eq!(argv[4], "sd-01JX");
        assert_eq!(argv[6], "edge");
    }

    #[test]
    fn a_value_with_spaces_and_metacharacters_stays_one_argv_element() {
        // The whole point of an axis value cannot become a second
        // argument or a second command, however it is spelled.
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
note = ["a b; rm -rf /  $(whoami) 'quoted'"]
[job]
command = ["echo", "{note}"]
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let jobs = manifest.expand(256).unwrap();
        let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
        let RenderedCommand::Argv(argv) = rendered.command else {
            panic!("expected argv");
        };
        assert_eq!(argv.len(), 2);
        assert_eq!(argv[1], "a b; rm -rf /  $(whoami) 'quoted'");
    }

    #[test]
    fn an_unknown_variable_is_refused_and_the_message_lists_what_would_work() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
seed = [1]
[job]
command = ["run", "--seed", "{sed}"]
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        let message = err.to_string();
        assert!(message.contains("{sed}"), "{message}");
        assert!(message.contains("seed"), "{message}");
        assert!(message.contains("job_id"), "{message}");
    }

    #[test]
    fn a_gang_variable_used_in_a_matrix_says_so_rather_than_unknown() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run", "--rank", "{rank}"]
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        let message = err.to_string();
        assert!(message.contains("gang variable"), "{message}");
    }

    #[test]
    fn doubled_braces_render_as_literals() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["python", "-c", "print(f'{{}}')"]
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let jobs = manifest.expand(256).unwrap();
        let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
        let RenderedCommand::Argv(argv) = rendered.command else {
            panic!("expected argv");
        };
        assert_eq!(argv[2], "print(f'{}')");
    }

    #[test]
    fn an_unbalanced_brace_is_an_error_rather_than_silent_truncation() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run", "{seed"]
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(
            matches!(err, ManifestError::UnbalancedBrace { .. }),
            "{err}"
        );
    }

    #[test]
    fn an_empty_axis_is_refused_because_it_would_expand_to_nothing() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
seed = []
[job]
command = ["run"]
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(matches!(err, ManifestError::EmptyAxis { .. }), "{err}");
    }

    #[test]
    fn an_axis_may_not_shadow_a_builtin() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
host = ["a", "b"]
[job]
command = ["run", "{host}"]
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(matches!(err, ManifestError::ReservedAxis { .. }), "{err}");
    }

    #[test]
    fn a_manifest_with_no_matrix_is_one_job() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["sleep", "60"]
"#;
        let jobs = Manifest::from_toml(text).unwrap().expand(256).unwrap();
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].axes.is_empty());
    }

    #[test]
    fn the_shell_form_is_accepted_and_stays_distinguishable() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = "ls | wc -l"
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        assert!(manifest.job.command.as_ref().unwrap().is_shell());
        let jobs = manifest.expand(256).unwrap();
        let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
        assert_eq!(
            rendered.command,
            RenderedCommand::Shell("ls | wc -l".to_owned())
        );
    }

    #[test]
    fn a_gang_manifest_parses_but_does_not_expand_at_m1() {
        let text = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge"
workers = 4
coord_port = 5555

[job]
command = ["python", "main.py"]

[rank.0]
on = "edge"
slots_per_job = 0
command = ["python", "learner.py"]
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        assert_eq!(manifest.manifest.kind, ManifestKind::Gang);
        assert_eq!(manifest.rank.len(), 1);
        let err = manifest.expand(256).unwrap_err();
        assert!(
            matches!(err, ManifestError::GangNotSupported { .. }),
            "{err}"
        );
    }

    #[test]
    fn a_gang_preference_is_refused_rather_than_ignored() {
        // Gang placement never consults `prefer`; accepting it would make a
        // `prefer = "coolest"` gang look honoured while it packed or spread.
        let text = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge"
workers = 2
coord_port = 5555
prefer = "coolest"

[job]
command = ["python", "main.py"]
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(
            matches!(err, ManifestError::UnimplementedKey { key: "prefer", .. }),
            "{err}"
        );
        let plain = text.replace("prefer = \"coolest\"\n", "");
        Manifest::from_toml(&plain).unwrap().validate().unwrap();
    }

    #[test]
    fn gang_keys_in_a_matrix_manifest_are_refused_rather_than_ignored() {
        // Silently ignoring `workers` would run one job where nine were asked
        // for, which looks like a scheduler bug rather than a manifest one.
        let text = r#"
[manifest]
name = "n"
on = "edge"
workers = 9
[job]
command = ["run"]
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(
            matches!(err, ManifestError::GangKeyInMatrix { .. }),
            "{err}"
        );
    }

    #[test]
    fn a_misspelled_key_is_refused_rather_than_ignored() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
requires = ["gpu"]
[job]
command = ["run"]
"#;
        let err = Manifest::from_toml(text).unwrap_err();
        assert!(matches!(err, ManifestError::Parse { .. }), "{err}");
    }

    #[test]
    fn the_job_count_is_computed_without_building_the_product() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
a = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
b = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
c = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
[job]
command = ["run"]
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        assert_eq!(manifest.job_count(), 1000);
        let err = manifest.expand(256).unwrap_err();
        assert!(matches!(err, ManifestError::TooManyJobs { .. }), "{err}");
    }

    #[test]
    fn axis_values_may_be_numbers_and_render_without_decoration() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
lr = [0.001, 1.0]
n = [8]
flag = [true]
[job]
command = ["run", "{lr}", "{n}", "{flag}"]
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let jobs = manifest.expand(256).unwrap();
        let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
        let RenderedCommand::Argv(argv) = rendered.command else {
            panic!("expected argv");
        };
        assert_eq!(argv[1..], ["0.001", "8", "true"]);
    }

    #[test]
    fn a_self_referential_tag_is_refused() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run"]
tag = "x-{tag}"
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(
            matches!(err, ManifestError::SelfReferentialTag { .. }),
            "{err}"
        );
    }

    /// A rank override's environment reaches the same `export` as the base
    /// job's, so a name the base job could not carry is refused for a rank
    /// too, before any rank is placed.
    #[test]
    fn an_unexportable_rank_env_name_is_refused_at_validation() {
        let text = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge"
workers = 2
coord_port = 5555
[job]
command = ["run"]
env = { GOOD = "1" }
[rank.1]
env = { "BAD-NAME" = "1" }
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(
            matches!(&err, ManifestError::InvalidEnvName { name } if name == "BAD-NAME"),
            "{err}"
        );
    }

    #[test]
    fn an_unexportable_env_name_is_refused_at_parse_time() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run"]
env = { "BAD-NAME" = "1" }
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        assert!(matches!(err, ManifestError::InvalidEnvName { .. }), "{err}");
    }

    #[test]
    fn a_multibyte_character_survives_the_template_parser() {
        let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
who = ["wörld"]
[job]
command = ["echo", "héllo {who} ✓"]
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let jobs = manifest.expand(256).unwrap();
        let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
        let RenderedCommand::Argv(argv) = rendered.command else {
            panic!("expected argv");
        };
        assert_eq!(argv[1], "héllo wörld ✓");
    }

    #[test]
    fn a_per_job_override_wins_over_the_manifest_default() {
        let text = r#"
[manifest]
name = "n"
on = "@queues"
require = ["gpu"]
slots_per_job = 2
[job]
command = ["run"]
slots_per_job = 0
on = "edge"
require = []
"#;
        let jobs = Manifest::from_toml(text).unwrap().expand(256).unwrap();
        assert_eq!(jobs[0].slots, 0);
        assert_eq!(jobs[0].on, "edge");
        assert!(jobs[0].require.is_empty());
    }

    #[test]
    fn matrix_previews_render_a_subset_without_reparsing_axes_or_exposing_env() {
        let text = r#"
[manifest]
name = "preview"
on = "edge"
require = ["gpu"]
[matrix]
algo = ["sac"]
value = ["a b; $(touch /tmp/pwned) {host}"]
[job]
command = ["train", "{algo}", "{value}", "{job_id}", "{host}", "{{.ID}}", "{{{{"]
env = { SECRET = "never in preview" }
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let planned = manifest.expand(256).unwrap();
        let previews = preview_matrix(&manifest, &planned[..1]).unwrap();
        assert_eq!(previews.len(), 1);
        assert_eq!(previews[0].index, planned[0].index);
        assert_eq!(previews[0].axes, planned[0].axes);
        assert_eq!(previews[0].slots, planned[0].slots);
        assert_eq!(previews[0].require, vec!["gpu"]);
        assert!(previews[0].rank.is_none());
        assert!(previews[0].brace_escapes);

        let RenderedCommand::Argv(argv) = &previews[0].command else {
            panic!("expected argv preview");
        };
        assert_eq!(argv[1], "sac");
        assert_eq!(argv[2], "a b; $(touch /tmp/pwned) {host}");
        assert_eq!(argv[3], "{job_id}");
        assert_eq!(argv[4], "{host}");
        assert_eq!(argv[5], "{.ID}");
        assert_eq!(argv[6], "{{");
        assert_eq!(
            previews[0].human_command_line(),
            "train sac 'a b; $(touch /tmp/pwned) {host}' '{job_id}' '{host}' '{.ID}' '{{'"
        );

        let json = serde_json::to_value(&previews[0]).unwrap();
        assert!(json.get("env").is_none());
        assert!(!json.to_string().contains("never in preview"));
        assert!(json["command"].is_array());
        assert!(json.get("rank").is_none());
        assert!(json.get("brace_escapes").is_some());
    }

    #[test]
    fn matrix_preview_skips_private_env_and_cwd_templates() {
        let text = r#"
[manifest]
name = "private-preview"
on = "edge"
[matrix]
seed = [1]
[job]
command = ["run", "{seed}"]
cwd = "/private/super-secret{"
env = { TOKEN = "{super-secret-placeholder}" }
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let planned = vec![PlannedJob {
            index: 0,
            axes: BTreeMap::from([(String::from("seed"), String::from("1"))]),
            slots: 1,
            require: Vec::new(),
            on: String::from("edge"),
        }];

        let previews = preview_matrix(&manifest, &planned).unwrap();
        assert_eq!(previews.len(), 1);
        assert_eq!(
            previews[0].command,
            RenderedCommand::Argv(vec![String::from("run"), String::from("1")])
        );
    }

    #[test]
    fn private_env_planning_redacts_unbalanced_values() {
        let text = r#"
[manifest]
name = "private-env"
on = "edge"
[job]
command = ["run"]
env = { TOKEN = "super-secret{" }
"#;
        let err = Manifest::from_toml(text).unwrap().expand(256).unwrap_err();
        let message = err.to_string();
        assert!(
            matches!(err, ManifestError::UnbalancedBrace { .. }),
            "{message}"
        );
        assert!(message.contains("env.TOKEN"), "{message}");
        assert!(!message.contains("super-secret"), "{message}");
    }

    #[test]
    fn private_env_validation_redacts_unknown_placeholders() {
        let text = r#"
[manifest]
name = "private-env"
on = "edge"
[job]
command = ["run"]
env = { TOKEN = "{super-secret-placeholder}" }
"#;
        let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
        let message = err.to_string();
        assert!(
            matches!(err, ManifestError::UnknownVariable { .. }),
            "{message}"
        );
        assert!(message.contains("env.TOKEN"), "{message}");
        assert!(!message.contains("super-secret-placeholder"), "{message}");
    }

    #[test]
    fn shell_previews_keep_the_explicit_shell_form() {
        let text = r#"
[manifest]
name = "shell-preview"
on = "edge"
[job]
command = "printf '%s' '{job_id}' | sed 's/{host}/x/'"
"#;
        let manifest = Manifest::from_toml(text).unwrap();
        let planned = manifest.expand(256).unwrap();
        let previews = preview_matrix(&manifest, &planned).unwrap();
        assert_eq!(
            previews[0].command,
            RenderedCommand::Shell("printf '%s' '{job_id}' | sed 's/{host}/x/'".to_owned())
        );
        assert_eq!(
            previews[0].human_command_line(),
            "printf '%s' '{job_id}' | sed 's/{host}/x/'"
        );
        assert!(!previews[0].brace_escapes);
    }

    #[test]
    fn human_preview_appends_brace_guidance_only_when_needed() {
        let preview = JobPreview {
            index: 4,
            axes: BTreeMap::new(),
            slots: 1,
            require: Vec::new(),
            rank: None,
            command: RenderedCommand::Argv(
                ["docker", "inspect", "{.ID}", "{{"]
                    .into_iter()
                    .map(ToOwned::to_owned)
                    .collect(),
            ),
            brace_escapes: true,
        };
        let mut output = String::from("header");
        append_command_previews(&mut output, &[preview]);
        assert!(output.starts_with("header\n  ["));
        assert!(output.contains("docker inspect '{.ID}' '{{'"));
        assert!(output.contains("{{.ID}}` becomes `{.ID}`"));
        assert!(output.contains("{{{{` becomes `{{`"));
    }

    #[cfg(feature = "schema")]
    #[test]
    fn preview_schema_keeps_command_untagged_and_brace_flag_optional() {
        let schema = schemars::schema_for!(JobPreview);
        let value = serde_json::to_value(schema).unwrap();
        let properties = &value["properties"];
        assert!(properties["command"].is_object());
        assert!(properties["brace_escapes"].is_object());
        assert!(
            !value["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field == "brace_escapes")
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod placement_policy_tests {
    use super::*;

    fn document(keys: &str, gang: bool) -> Manifest {
        Manifest::from_toml(&format!(
            "[manifest]\nname = 'policy'\non = '@all'\n{}\n{keys}\n[job]\ncommand = ['true']\n",
            if gang {
                "kind = 'gang'\nworkers = 1"
            } else {
                ""
            }
        ))
        .unwrap()
    }

    #[test]
    fn size_units_and_invalid_sizes_are_checked() {
        for (raw, kib) in [
            ("0", 0),
            ("1", 1),
            ("1024", 1),
            ("1025", 2),
            ("1K", 1),
            ("2M", 2048),
            ("500G", 524_288_000),
            ("1T", 1_073_741_824),
            ("18446744073709551615", 18_014_398_509_481_984),
        ] {
            assert_eq!(parse_size_kib(raw), Some(kib), "{raw}");
        }
        for raw in [
            "",
            "G",
            "-1",
            "+1",
            "1g",
            "1GB",
            "1.5G",
            " 1K",
            "1 K",
            "18446744073709551616",
            "18446744073709551615K",
        ] {
            assert_eq!(parse_size_kib(raw), None, "{raw}");
        }
    }

    #[test]
    fn memory_max_uses_exact_binary_bytes_and_rejects_invalid_values() {
        assert_eq!(parse_size_bytes("1"), Some(1));
        assert_eq!(parse_size_bytes("2K"), Some(2 * 1024));
        assert_eq!(parse_size_bytes("3M"), Some(3 * 1024 * 1024));
        assert_eq!(parse_size_bytes("4G"), Some(4 * 1024 * 1024 * 1024));
        assert_eq!(parse_size_bytes("5T"), Some(5 * 1024u64.pow(4)));
        assert_eq!(parse_size_bytes("18446744073709551616"), None);
        assert_eq!(parse_size_bytes("18446744073709551615K"), None);
        assert_eq!(parse_size_bytes("1.5G"), None);

        let manifest = document("memory_max = '3G'", false);
        manifest.validate().unwrap();
        assert_eq!(
            manifest.manifest.memory_max_bytes(),
            Some(3 * 1024 * 1024 * 1024)
        );
        assert!(document("memory_max = 'bad'", false).validate().is_err());
        assert!(Manifest::from_toml(
            "[manifest]\nname = 'policy'\non = '@all'\nmemory_mxa = '1G'\n[job]\ncommand = ['true']"
        )
        .is_err());
        document("memory_max = '1G'", true).validate().unwrap();
    }

    #[test]
    fn placement_disk_paths_follow_the_job_cwd_only_when_disk_matters() {
        let paths = |keys: &str, cwd: Option<&str>| {
            let cwd = cwd.map_or_else(String::new, |cwd| format!("cwd = '{cwd}'\n"));
            Manifest::from_toml(&format!(
                "[manifest]\nname = 'disk'\non = '@all'\n{keys}\n[matrix]\nrepo = ['a']\n[job]\n{cwd}command = ['true']\n"
            ))
            .unwrap()
            .placement_disk_paths()
        };
        assert!(paths("", Some("/scratch")).is_empty());
        assert!(paths("prefer = 'least-loaded'", None).is_empty());
        assert_eq!(paths("min_disk_avail = '1G'", None), ["~"]);
        assert_eq!(
            paths("prefer = 'most-disk'", Some("/scratch/run")),
            ["/scratch/run"]
        );
        let floor = "min_disk_avail = '1G'";
        assert_eq!(paths(floor, Some("~/projects/{repo}")), ["~/projects"]);
        assert_eq!(paths(floor, Some("~/{repo}")), ["~"]);
        assert_eq!(paths(floor, Some("/{repo}/x")), ["/"]);
        assert_eq!(paths(floor, Some("{repo}")), ["."]);
        assert_eq!(paths(floor, Some("runs/{repo}")), ["runs"]);
        // Escaped braces are literal, as rendering makes them.
        assert_eq!(
            paths(floor, Some("/scratch/{{literal}}/run")),
            ["/scratch/{literal}/run"]
        );
        assert_eq!(paths(floor, Some("/s/{{x}}/{repo}/y")), ["/s/{x}"]);
    }

    #[test]
    fn a_cwd_axis_that_can_leave_its_directory_is_measured_at_each_value() {
        let paths = |dest: &str, cwd: &str| {
            Manifest::from_toml(&format!(
                "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
                 [matrix]\ndest = {dest}\nrepo = ['a', 'b']\n\
                 [job]\ncwd = '{cwd}'\ncommand = ['true']\n"
            ))
            .unwrap()
            .placement_disk_paths()
        };
        let mounts = "['/lowspace', '/bigdisk', '/lowspace']";
        assert_eq!(
            paths(mounts, "{dest}/work"),
            ["/bigdisk/work", "/lowspace/work"]
        );
        // Each value is measured up to the next variable, as a literal
        // prefix is.
        assert_eq!(
            paths(mounts, "{dest}/work/{repo}"),
            ["/bigdisk/work", "/lowspace/work"]
        );
        assert_eq!(paths(mounts, "{dest}"), ["/bigdisk", "/lowspace"]);
        // A job whose value only descends is measured above it.
        assert_eq!(paths("['~/runs', 'local']", "{dest}"), [".", "~/runs"]);
        // A value is not a template: its braces stay as written.
        assert_eq!(paths("['/s/{x}']", "{dest}/w"), ["/s/{x}/w"]);
        // An empty value roots the rest at `/`; `..` leaves the login
        // directory upwards.
        assert_eq!(paths("['', 'x']", "{dest}/work"), [".", "/work"]);
        assert_eq!(paths("['..', 'x']", "{dest}/work"), [".", "../work"]);
        // Plain names keep every job in one directory: the login directory.
        assert_eq!(paths("['x', 'y', '.']", "{dest}/work"), ["."]);
        assert_eq!(paths(mounts, "{repo}/work"), ["."]);
        // A builtin's value is not known before launch.
        assert_eq!(paths(mounts, "{host}/work"), ["."]);
        // Past a literal directory, `..` still climbs out of it, while an
        // absolute value only descends into it.
        assert_eq!(
            paths("['..', 'x']", "/data/{dest}/w"),
            ["/data", "/data/../w"]
        );
        assert_eq!(
            paths("['x/../..', 'y']", "/data/{dest}"),
            ["/data", "/data/x/../.."]
        );
        assert_eq!(paths(mounts, "/data/{dest}"), ["/data"]);
        // A relative path at the start only descends from the login
        // directory.
        assert_eq!(paths("['a/b', 'c']", "{dest}/w"), ["."]);
        // Right after another variable an absolute value only descends.
        assert_eq!(paths("['/abs']", "{repo}{dest}"), ["."]);
        // An axis before the climb is rendered with it, at every
        // combination.
        assert_eq!(
            paths("['..', 'x']", "/data/{repo}/{dest}"),
            ["/data", "/data/a/..", "/data/b/.."]
        );
        // A literal `..` climbs too, so the axes before it are rendered.
        assert_eq!(
            paths(mounts, "/data/{repo}/../x"),
            ["/data/a/../x", "/data/b/../x"]
        );
        assert_eq!(paths(mounts, "/data/{repo}/..x"), ["/data"]);
        // A builtin after the last climb is cut, as an axis is.
        assert_eq!(
            paths("['..', 'x']", "/data/{dest}/{host}"),
            ["/data", "/data/.."]
        );
        assert_eq!(paths("['x', 'y']", "/data/{dest}/w"), ["/data"]);
        // A `..` can form where a value meets literal text or another value.
        assert_eq!(paths("['.', 'y']", "/data/.{dest}"), ["/data", "/data/.."]);
        assert_eq!(paths("['', 'y']", "/data/..{dest}"), ["/data", "/data/.."]);
        assert_eq!(
            paths("['.', 'y']", "/data/{dest}{dest}/w"),
            ["/data", "/data/../w"]
        );
        // `~` and a value name another account's home.
        assert_eq!(paths("['root']", "~{dest}/w"), ["~root/w"]);
        // `[job] tag` stands in for `{tag}`, as rendering substitutes it;
        // without one, `{tag}` is the job id.
        let tagged = |tag: &str| {
            Manifest::from_toml(&format!(
                "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
                 [matrix]\ndest = ['..', 'x']\n\
                 [job]\n{tag}cwd = '/data/{{tag}}/w'\ncommand = ['true']\n"
            ))
            .unwrap()
        };
        let with_tag = tagged("tag = 'run-{dest}/{dest}'\n");
        with_tag.validate().unwrap();
        assert_eq!(
            with_tag.placement_disk_paths(),
            ["/data", "/data/run-../../w"]
        );
        assert_eq!(tagged("").placement_disk_paths(), ["/data"]);
    }

    #[test]
    fn disk_paths_a_policy_cannot_measure_are_refused() {
        let manifest = |keys: &str, count: usize| {
            let values = (0..count)
                .map(|i| format!("'/{i:0>200}'"))
                .collect::<Vec<_>>()
                .join(", ");
            Manifest::from_toml(&format!(
                "[manifest]\nname = 'disk'\non = '@all'\n{keys}\n\
                 [matrix]\ndest = [{values}]\n[job]\ncwd = '{{dest}}'\ncommand = ['true']\n"
            ))
            .unwrap()
        };
        // Each directory's line costs 217 bytes: 64 fit in 16 KiB, 128 do not.
        assert_eq!(super::disk_line_bytes(&format!("/{:0>200}", 0)), 217);
        let fits = manifest("min_disk_avail = '1G'", 64);
        fits.validate().unwrap();
        assert_eq!(fits.placement_disk_paths().len(), 64);
        let over = manifest("prefer = 'most-disk'", 128);
        assert!(matches!(
            over.validate(),
            Err(ManifestError::DiskPathsTooLarge {
                limit: DISK_PATHS_BUDGET,
                ..
            })
        ));
        // Unvalidated, it is measured above its first variable.
        assert_eq!(over.placement_disk_paths(), ["."]);
        // Without a disk policy nothing is measured, so nothing is refused.
        manifest("", 128).validate().unwrap();
        // A builtin's value is not known before launch, so a climb past one
        // cannot be measured; unvalidated, the cwd is measured above its
        // first variable.
        let past = |cwd: &str| {
            Manifest::from_toml(&format!(
                "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
                 [matrix]\ndest = ['..', 'x']\n[job]\ncwd = '{cwd}'\ncommand = ['true']\n"
            ))
            .unwrap()
        };
        for cwd in ["/data/{host}/{dest}", "/data/{job_id}/../x", "{tag}/{dest}"] {
            assert!(
                matches!(
                    past(cwd).validate(),
                    Err(ManifestError::CwdClimbsPastBuiltin { .. })
                ),
                "{cwd}"
            );
        }
        assert_eq!(
            past("/data/{host}/{dest}").placement_disk_paths(),
            ["/data"]
        );
        past("/data/{dest}/{host}").validate().unwrap();
        // Repeats are charged too, so a huge matrix of one directory stops
        // the walk rather than running through every combination.
        let repeated = Manifest::from_toml(&format!(
            "[manifest]\nname = 'disk'\non = '@all'\nmin_disk_avail = '1G'\n\
             [matrix]\na = [{list}]\nb = [{list}]\nc = ['..']\n\
             [job]\ncwd = '{{a}}/{{b}}/{{c}}'\ncommand = ['true']\n",
            list = vec!["'x'"; 1000].join(", ")
        ))
        .unwrap();
        assert!(matches!(
            repeated.validate(),
            Err(ManifestError::DiskPathsTooLarge { .. })
        ));
    }

    #[test]
    fn policy_keys_parse_validate_and_gangs_refuse_each() {
        let keys = [
            (
                "window",
                "window = { tz = 'Europe/Paris', open = '22:00', close = '06:00' }",
            ),
            ("min_disk_avail", "min_disk_avail = '500G'"),
            ("unattended", "unattended = { idle_hours = 24 }"),
            ("prefer", "prefer = 'most-disk'"),
        ];
        let manifest = document(
            &keys
                .iter()
                .map(|(_, key)| *key)
                .collect::<Vec<_>>()
                .join("\n"),
            false,
        );
        manifest.validate().unwrap();
        assert_eq!(manifest.manifest.min_disk_kib(), Some(524_288_000));
        assert!(manifest.manifest.policy().is_active());
        assert_eq!(manifest.manifest.prefer, Some(Prefer::MostDisk));
        assert_eq!(Prefer::MostDisk.to_string(), "most-disk");
        for (key, source) in keys {
            assert!(
                matches!(document(source, true).validate(), Err(ManifestError::UnimplementedKey { key: actual, .. }) if actual == key)
            );
        }
        assert!(!document("", false).manifest.policy().is_active());
    }

    #[test]
    fn policy_validation_refuses_bad_edges_sizes_and_timezones() {
        for (open, close, tz) in [
            ("22:00", "22:00", "UTC"),
            ("24:00", "06:00", "UTC"),
            ("2:00", "06:00", "UTC"),
            ("22:60", "06:00", "UTC"),
            ("22:00", "06:00", " "),
        ] {
            assert!(
                document(
                    &format!("window = {{ tz = '{tz}', open = '{open}', close = '{close}' }}"),
                    false
                )
                .validate()
                .is_err()
            );
        }
        assert!(
            document("min_disk_avail = 'bad'", false)
                .validate()
                .is_err()
        );
        #[cfg(feature = "system")]
        assert!(
            document(
                "window = { tz = 'No/Such_Zone', open = '22:00', close = '06:00' }",
                false
            )
            .validate()
            .is_err()
        );
    }

    #[cfg(feature = "system")]
    fn window(open: &str, close: &str) -> Window {
        Window {
            tz: "Europe/Paris".to_owned(),
            open: open.to_owned(),
            close: close.to_owned(),
        }
    }

    #[cfg(feature = "system")]
    #[test]
    fn window_edges_midnight_and_both_dst_transitions() {
        let night = window("22:00", "06:00");
        for (timestamp, inside) in [
            ("2026-10-18T19:59:59Z", false),
            ("2026-10-18T20:00:00Z", true),
            ("2026-10-19T00:00:00Z", true),
            ("2026-10-19T03:59:59Z", true),
            ("2026-10-19T04:00:00Z", false),
            ("2026-10-25T00:59:59Z", true),
            ("2026-10-25T01:00:00Z", true),
            ("2026-10-25T04:59:59Z", true),
            ("2026-10-25T05:00:00Z", false),
            ("2026-03-29T00:59:59Z", true),
            ("2026-03-29T01:00:00Z", true),
            ("2026-03-29T03:59:59Z", true),
            ("2026-03-29T04:00:00Z", false),
        ] {
            assert_eq!(
                night.contains(timestamp.parse().unwrap()).unwrap(),
                inside,
                "{timestamp}"
            );
        }
        let day = window("08:00", "17:00");
        for (timestamp, inside) in [
            ("2026-10-18T06:00Z", true),
            ("2026-10-18T14:59:59Z", true),
            ("2026-10-18T15:00Z", false),
        ] {
            assert_eq!(day.contains(timestamp.parse().unwrap()).unwrap(), inside);
        }
    }

    #[cfg(feature = "system")]
    #[test]
    fn next_open_uses_civil_days_and_dst_transitions() {
        for (now, expected) in [
            ("2026-10-18T12:00Z", "2026-10-18T20:00Z"),
            ("2026-10-18T20:00Z", "2026-10-18T20:00Z"),
            ("2026-10-18T21:00Z", "2026-10-19T20:00Z"),
            ("2026-10-24T21:00Z", "2026-10-25T21:00Z"),
            ("2026-03-28T22:00Z", "2026-03-29T20:00Z"),
        ] {
            assert_eq!(
                window("22:00", "06:00")
                    .next_open(now.parse().unwrap())
                    .unwrap()
                    .timestamp(),
                expected.parse::<jiff::Timestamp>().unwrap()
            );
        }
        let repeated = window("02:30", "02:45");
        assert_eq!(
            repeated
                .next_open("2026-10-25T00:50Z".parse().unwrap())
                .unwrap()
                .timestamp(),
            "2026-10-25T01:30Z".parse::<jiff::Timestamp>().unwrap()
        );
        let skipped = window("02:10", "02:50");
        assert_eq!(
            skipped
                .next_open("2026-03-29T00:00Z".parse().unwrap())
                .unwrap()
                .timestamp(),
            "2026-03-30T00:10Z".parse::<jiff::Timestamp>().unwrap()
        );
        let edge = window("02:30", "06:00");
        assert_eq!(
            edge.next_open("2026-10-25T00:00Z".parse().unwrap())
                .unwrap()
                .timestamp(),
            "2026-10-25T00:30Z".parse::<jiff::Timestamp>().unwrap()
        );
        assert_eq!(
            edge.next_open("2026-03-29T00:00Z".parse().unwrap())
                .unwrap()
                .timestamp(),
            "2026-03-29T01:00Z".parse::<jiff::Timestamp>().unwrap()
        );
    }
}
