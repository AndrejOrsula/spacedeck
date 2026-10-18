//! Job identity, state, and the target-side layout that records both.
//!
//! A job is a detached process on one target host with a paper trail that does
//! not depend on the client that started it. Everything in this module is about
//! that paper trail: what it is called, where it lives, what states it can be
//! in, and how a reader decides that a job which *claims* to be running is not.
//!
//! The types here are deliberately free of the `system` feature. A browser
//! frontend renders job states it received over HTTP; it never mints an id and
//! never reads `/proc`. Only [`JobId::mint`] needs an operating system, and it
//! is the one gated item.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

/// The prefix every job id carries.
///
/// Present so that a job id is recognisable in a log line, a directory listing
/// or an agent's argument, and so that a mistyped manifest id fails as "not a
/// job id" rather than as "no such job".
pub const JOB_ID_PREFIX: &str = "sd-";

/// Directory name, under the state root, holding one entry per non-terminal
/// job.
///
/// An index rather than a glob over `jobs/`: job directories are retained after
/// exit for their logs, and a host with thousands of them must not cost
/// thousands of reads on every poll tick.
pub const ACTIVE_DIR: &str = "active";

/// Metadata schema for jobs whose durable identity is tied to a coordinated
/// manifest run. Legacy jobs retain [`crate::contract::SCHEMA`].
pub const JOB_META_V2_SCHEMA: &str = "spacedeck/job-v2";

/// Version of the target-side lifecycle protocol introduced with the
/// launch-owned controller.
///
/// This is separate from [`crate::contract::SCHEMA`].  The latter describes
/// public JSON and metadata fields; this value gates mutating shell scripts so
/// an older record is never interpreted as if it carried a safe controller.
///
/// It is also separate from [`LIFECYCLE_EVENT_SCHEMA`]: this constant names
/// the *record* protocol written to the `lifecycle_version` file, and is what
/// a cancel script checks before it trusts the controller; the event schema
/// names the shape of one line of `events.jsonl`, the diagnostic journal a
/// reader tolerates rather than gates on.  The two moved independently
/// (the record protocol is at v2, the event line still at v1) and neither
/// implies the other.
pub const LIFECYCLE_PROTOCOL: &str = "spacedeck/lifecycle-v2";

/// The `schema` value every writer of `events.jsonl` puts on a line today.
///
/// A line carrying any other value is kept with its schema string verbatim so
/// a newer target's journal still reads in order; nothing here refuses
/// it.
pub const LIFECYCLE_EVENT_SCHEMA: &str = "spacedeck/lifecycle-v1";

/// Version of the private controller request frame.
pub const CONTROL_PROTOCOL: &str = "spacedeck/control-v2";

/// Maximum retained lifecycle journal size, in bytes.
///
/// Events are a bounded diagnostic trail.  Terminal status and result files
/// remain authoritative when the journal reaches this limit.
pub const LIFECYCLE_EVENT_CAP_BYTES: u64 = 64 * 1024;

/// Maximum retained lifecycle journal length, in lines.
///
/// The target trims the file to this many lines when it passes
/// [`LIFECYCLE_EVENT_CAP_BYTES`]; the reader applies the same bound so a
/// journal that outgrew the trim between two writes still costs a client no
/// more than this many entries.
pub const LIFECYCLE_EVENT_CAP_LINES: usize = 256;

/// One line of a job's `events.jsonl`.
///
/// A diagnostic trail, never an authority: the terminal `status` file and the
/// `result_line` remain the truth about a job, and an event never overrides
/// them.  What this gives a post-mortem is the *order* of what happened —
/// `cancel_requested` before `term_sent` before `killed` — which the marker
/// files alone cannot say.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleEvent {
    /// The event name, as the writer spelled it (`supervisor_started`,
    /// `payload_started`, `cancel_requested`, `term_sent`, `killed`, ...).
    pub event: String,
    /// The line's own schema tag, usually [`LIFECYCLE_EVENT_SCHEMA`].
    ///
    /// Kept verbatim rather than validated: a reader that does not know the
    /// value still shows the event, and the string says which writer produced
    /// it.
    pub schema: String,
}

/// A job's lifecycle journal as one reader saw it.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleJournal {
    /// The events, in file order, bounded to [`LIFECYCLE_EVENT_CAP_LINES`].
    #[serde(default)]
    pub events: Vec<LifecycleEvent>,
    /// Lines nothing could use: not JSON, not an object with a string
    /// `event`, or written for a different job than the one asked about.
    ///
    /// Counted rather than dropped silently, so an agent reading three events
    /// and a `skipped` of two knows the journal held more than it can see.
    #[serde(default)]
    pub skipped: usize,
}

impl LifecycleJournal {
    /// Parses the text of one `events.jsonl` for job `id`.
    ///
    /// Only the last [`LIFECYCLE_EVENT_CAP_LINES`] non-empty lines are
    /// considered, so the allocation is bounded whatever the file holds.
    /// Within that window, file order is kept; each line is one JSON object
    /// with a string `event`, a string `schema` (missing reads as empty) and
    /// a `job_id` equal to `id`.  Anything else counts in
    /// [`Self::skipped`] and is otherwise ignored.
    #[must_use]
    pub fn parse(text: &str, id: &JobId) -> Self {
        // The window is taken from the end, so neither the scan nor the
        // collected slices grow past the cap however long the journal is.
        let mut lines: Vec<&str> = text
            .lines()
            .rev()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .take(LIFECYCLE_EVENT_CAP_LINES)
            .collect();
        lines.reverse();
        let mut journal = Self::default();
        for line in lines {
            match parse_lifecycle_line(line, id) {
                Some(event) => journal.events.push(event),
                None => journal.skipped += 1,
            }
        }
        journal
    }
}

/// One journal line, or `None` for one that is not an event of job `id`.
fn parse_lifecycle_line(line: &str, id: &JobId) -> Option<LifecycleEvent> {
    #[derive(Deserialize)]
    struct Line {
        event: String,
        #[serde(default)]
        schema: String,
        #[serde(default)]
        job_id: Option<String>,
    }
    let parsed: Line = serde_json::from_str(line).ok()?;
    if parsed.job_id.as_deref() != Some(id.as_str()) {
        return None;
    }
    Some(LifecycleEvent {
        event: parsed.event,
        schema: parsed.schema,
    })
}

/// A job identifier: `sd-` followed by a ULID.
///
/// Sortable by construction, and collision-free across clients without any
/// coordination — which matters because several clients submit to the same
/// fleet (the premise).
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(String);

impl JobId {
    /// Mints a fresh job id.
    #[cfg(feature = "system")]
    #[must_use]
    pub fn mint() -> Self {
        Self(format!("{JOB_ID_PREFIX}{}", ulid::Ulid::generate()))
    }

    /// Parses an id, rejecting anything that could not have been minted here.
    ///
    /// The check is not decoration. A job id becomes a *path component* on
    /// every target, so accepting `../../etc` would turn a job query into a
    /// directory traversal — and the ids reaching this function come from
    /// agents and HTTP requests, not only from a human at a terminal.
    ///
    /// # Errors
    ///
    /// [`JobError::MalformedId`] when the prefix is missing or the remainder is
    /// not Crockford base32 of ULID length.
    pub fn parse(text: &str) -> Result<Self, JobError> {
        let body = text
            .strip_prefix(JOB_ID_PREFIX)
            .ok_or_else(|| JobError::MalformedId {
                text: text.to_owned(),
            })?;
        let looks_like_ulid = body.len() == 26
            && body
                .bytes()
                .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase());
        if !looks_like_ulid {
            return Err(JobError::MalformedId {
                text: text.to_owned(),
            });
        }
        Ok(Self(text.to_owned()))
    }

    /// The id as a string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// When this id was minted, in milliseconds since the Unix epoch.
    ///
    /// A ULID's leading 48 bits *are* that timestamp, so a job's age is
    /// readable from its name alone. That is worth a method rather than a
    /// round trip: `jobs` lists a whole fleet from one poll per host, and
    /// asking each job when it started would cost one read per job — the
    /// expense the design exists to avoid. It also means a browser, which has no
    /// host to ask, dates a job exactly as the terminal does.
    ///
    /// Returns `None` when the body is not decodable as Crockford base32.
    /// [`Self::parse`] admits the four letters Crockford excludes (`I`, `L`,
    /// `O`, `U`) because rejecting a *minted* id would be worse than admitting
    /// an impossible one, so an id that cannot be decoded is reachable and is
    /// reported as unknown rather than guessed at.
    #[must_use]
    pub fn submitted_at_ms(&self) -> Option<u64> {
        let body = self.0.strip_prefix(JOB_ID_PREFIX)?;
        let mut ms: u64 = 0;
        for byte in body.bytes().take(ULID_TIME_CHARS) {
            ms = ms * 32 + u64::from(crockford_value(byte)?);
        }
        Some(ms)
    }

    /// How many seconds old this job was at `now_ms`.
    ///
    /// The moment is a parameter rather than something read here, so that this
    /// crate keeps compiling for `wasm32-unknown-unknown`, where there is no
    /// system clock to read and [`std::time::SystemTime::now`] panics. Each
    /// face supplies the clock it has.
    ///
    /// Saturates at zero: a fleet whose clocks disagree by a second should
    /// render `0s`, never a negative age or a span from the far future.
    #[must_use]
    pub fn age_seconds(&self, now_ms: u64) -> Option<u64> {
        Some(now_ms.saturating_sub(self.submitted_at_ms()?) / 1000)
    }
}

/// How many leading characters of a ULID encode its timestamp.
///
/// 48 bits at five bits per character.
const ULID_TIME_CHARS: usize = 10;

/// The value of one Crockford base32 digit.
///
/// Crockford's alphabet omits `I`, `L`, `O` and `U` so that a human reading an
/// id aloud cannot confuse them with `1` and `0`. Those four are the reason
/// this is a table and not arithmetic on the byte.
fn crockford_value(byte: u8) -> Option<u8> {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    #[allow(clippy::cast_possible_truncation)]
    ALPHABET.iter().position(|c| *c == byte).map(|i| i as u8)
}

/// Renders a span the way an operator reads one at a glance.
///
/// Three characters wherever it can manage it, because this is a table column
/// beside an id that is already twenty-nine characters wide. The unit steps up
/// rather than the number growing: nobody reading a job list wants to count the
/// digits in `172800s` to find out that it is two days.
///
/// Lives here, next to the id it is usually rendering the age of, because the
/// terminal cockpit, the browser cockpit and the CLI all print this column and
/// a face that disagreed with another about how old a job is would be a bug
/// (06: the faces hold no logic of their own).
#[must_use]
pub fn short_span(seconds: u64) -> String {
    const MINUTE: u64 = 60;
    const HOUR: u64 = 60 * MINUTE;
    const DAY: u64 = 24 * HOUR;
    match seconds {
        s if s < MINUTE => format!("{s}s"),
        s if s < HOUR => format!("{}m", s / MINUTE),
        s if s < DAY => format!("{}h", s / HOUR),
        s => format!("{}d", s / DAY),
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Errors from the job layer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JobError {
    /// A string was used as a job id but could not have been minted as one.
    ///
    /// Job ids become path components on the target, so this is refused rather
    /// than passed through.
    #[error("{text:?} is not a job id (expected sd-<ULID>)")]
    MalformedId {
        /// The offending text.
        text: String,
    },
    /// A status file held something no version of spacedeck writes.
    #[error("unrecognised job status {text:?}")]
    UnknownStatus {
        /// The offending text.
        text: String,
    },
    /// A poll response line did not have the expected shape.
    #[error("cannot parse poll output: {reason}")]
    MalformedPoll {
        /// What was wrong with it.
        reason: String,
    },
}

/// Where a job is in its life.
///
/// The set is closed and every member is reachable; in particular `Lost` and
/// `Unkillable` are first-class states rather than error strings, because a
/// fleet tool that cannot say "this job's host rebooted" or "this process will
/// not die" has to say something false instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "state", content = "code")]
pub enum JobStatus {
    /// The job directory exists; the payload has not yet recorded its pgid.
    Launching,
    /// The payload is running and its process group is known.
    Running,
    /// The payload exited on its own, with this code.
    Exited(i32),
    /// A cancel is in progress.
    Killing,
    /// A cancel completed.
    Killed,
    /// The process group survived `SIGKILL`.
    ///
    /// Typical of a wedged NVIDIA context in D state. The slot is deliberately
    /// *not* reclaimed here: the work is still on the GPU, whatever the kernel
    /// thinks of the process.
    Unkillable,
    /// The job's process group is gone and no supervisor recorded an outcome.
    ///
    /// A reboot, a host wipe, or an OOM-killed supervisor. Terminal, and it
    /// frees the slot — distinct from `Killed` because nobody asked for it.
    Lost,
}

impl JobStatus {
    /// Parses the contents of a `status` file.
    ///
    /// # Errors
    ///
    /// [`JobError::UnknownStatus`] for anything else, including a truncated
    /// write — a status file is written by rename precisely so that this cannot
    /// normally happen, and reporting it beats guessing.
    pub fn parse(text: &str) -> Result<Self, JobError> {
        let text = text.trim();
        if let Some(code) = text.strip_prefix("exited:") {
            return code
                .parse::<i32>()
                .map(Self::Exited)
                .map_err(|_| JobError::UnknownStatus {
                    text: text.to_owned(),
                });
        }
        match text {
            "launching" => Ok(Self::Launching),
            "running" => Ok(Self::Running),
            "killing" => Ok(Self::Killing),
            "killed" => Ok(Self::Killed),
            "unkillable" => Ok(Self::Unkillable),
            "lost" => Ok(Self::Lost),
            _ => Err(JobError::UnknownStatus {
                text: text.to_owned(),
            }),
        }
    }

    /// Whether the job will never change state again on its own.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Exited(_) | Self::Killed | Self::Unkillable | Self::Lost
        )
    }

    /// Whether this state means the job ran to completion successfully.
    #[must_use]
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Exited(0))
    }

    /// Whether the job's slots should be considered occupied.
    ///
    /// `Unkillable` counts as occupied on purpose: the process is still there,
    /// and handing its GPU to the next job would double-book a card that is
    /// visibly busy.
    #[must_use]
    pub fn holds_slots(&self) -> bool {
        matches!(
            self,
            Self::Launching | Self::Running | Self::Killing | Self::Unkillable
        )
    }
}

impl fmt::Display for JobStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Launching => f.write_str("launching"),
            Self::Running => f.write_str("running"),
            Self::Exited(code) => write!(f, "exited:{code}"),
            Self::Killing => f.write_str("killing"),
            Self::Killed => f.write_str("killed"),
            Self::Unkillable => f.write_str("unkillable"),
            Self::Lost => f.write_str("lost"),
        }
    }
}

/// The identity guard against process-group id reuse.
///
/// A pgid is recycled after a reboot, so a live job and a vaporised one are
/// byte-identical on disk without this. Pairing the boot id with the fact that
/// the group is non-empty is what makes signalling safe: a pgid cannot be
/// recycled while its group has members, so within one boot a non-empty group
/// carrying the recorded pgid *is* the original group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartKey {
    /// The target's boot identifier at launch.
    pub boot_id: String,
    /// The session leader's start time, in clock ticks since boot.
    ///
    /// Kept as a secondary check. It is read from `/proc/<pid>/stat` after the
    /// **last** `)`, never by field position: `comm` may contain spaces and
    /// parentheses, and `prctl(PR_SET_NAME)` moves the boundary at runtime —
    /// Ray, torchelastic and gunicorn all rename themselves, and a positional
    /// parse would declare their jobs lost.
    pub start_time: u64,
}

impl StartKey {
    /// Parses the `start_key` file: boot id, a space, and the start time.
    ///
    /// # Errors
    ///
    /// [`JobError::MalformedPoll`] if the two fields are not both present.
    pub fn parse(text: &str) -> Result<Self, JobError> {
        let text = text.trim();
        let (boot_id, start_time) =
            text.split_once(' ')
                .ok_or_else(|| JobError::MalformedPoll {
                    reason: format!("start_key {text:?} has no start time"),
                })?;
        if boot_id.is_empty() || boot_id.chars().any(char::is_control) {
            return Err(JobError::MalformedPoll {
                reason: format!("start_key {text:?} has an invalid boot id"),
            });
        }
        let start_time = start_time
            .trim()
            .parse()
            .map_err(|_| JobError::MalformedPoll {
                reason: format!("start_key {text:?} has an invalid start time"),
            })?;
        Ok(Self {
            boot_id: boot_id.to_owned(),
            start_time,
        })
    }
}

/// `meta.json`: everything `jobs` and `cancel --manifest` need without any
/// client-side state.
///
/// The rule this encodes: the truth about a job is on the target that
/// runs it. A client that has never seen the manifest can still list, follow
/// and cancel its jobs, which is what makes `resume` work from a second
/// machine.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobMeta {
    /// Contract version, so an older client can refuse a newer layout.
    pub schema: String,
    /// Durable coordinated manifest identity. Present only with
    /// [`JOB_META_V2_SCHEMA`]; legacy v1 metadata omits it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<crate::run::RunId>,
    /// This job's id.
    pub job_id: JobId,
    /// The manifest that produced it, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_id: Option<String>,
    /// The gang it belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gang_id: Option<String>,
    /// Rank within the gang.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<u32>,
    /// Human label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// Inventory name of the host it was placed on.
    pub host: String,
    /// Submitting user, as the client understood it.
    pub owner: String,
    /// Client clock at submission, RFC 3339.
    ///
    /// Paired with the target-written `started_at` so that clock skew between a
    /// laptop and a lab machine is *visible* rather than silently reordering a
    /// job table.
    pub submitted_at: String,
    /// Slot directories this job holds, as target-side paths.
    ///
    /// Recorded so the supervisor can release them as a set, and so a reclaimer
    /// can tell which leases belong to a job it is investigating.
    #[serde(default)]
    pub slots: Vec<String>,
    /// Log size cap in bytes.
    pub log_cap_bytes: u64,
    /// The axis values that produced this job, for `--plan` and for requeue.
    #[serde(default)]
    pub axes: BTreeMap<String, String>,
    /// Target-owned workflow authority attributable to this job, when it is a
    /// guarded zero-slot stage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<crate::workflow::Context>,
    /// Stable target workflow stage identity, when [`Self::workflow`] exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_stage: Option<String>,
    /// Whether the workflow stage delegates completion to an external daemon.
    ///
    /// This is optional so ordinary jobs, and metadata written before the
    /// workflow policy existed, keep their existing JSON shape.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_external_work: Option<bool>,
}

impl JobMeta {
    /// Sets the coordinated run identity and upgrades the metadata schema.
    pub fn set_run_id(&mut self, run_id: crate::run::RunId) {
        JOB_META_V2_SCHEMA.clone_into(&mut self.schema);
        self.run_id = Some(run_id);
    }

    /// Sets the coordinated run identity and upgrades the metadata schema.
    #[must_use]
    pub fn with_run_id(mut self, run_id: crate::run::RunId) -> Self {
        self.set_run_id(run_id);
        self
    }

    /// Whether this record has a supported schema and matching run identity.
    ///
    /// V1 is valid only without a run ID. V2 is valid only with a canonical
    /// run ID. This pairing prevents either schema from silently conferring
    /// coordination that the writer did not record.
    #[must_use]
    pub fn is_supported_version(&self) -> bool {
        match (self.schema.as_str(), self.run_id.as_ref()) {
            (crate::contract::SCHEMA, None) => true,
            (JOB_META_V2_SCHEMA, Some(run_id)) => run_id.validate().is_ok(),
            _ => false,
        }
    }
}

/// The target-side state root, host-scoped.
///
/// The `<machine_id>` component is load-bearing rather than cosmetic. NFS home
/// directories are normal on lab and university fleets, and without host
/// scoping a single `slots/` tree would serve every machine that mounts one:
/// five GPUs collapsing into one leasable slot, while the reconcile pass read
/// every other host's pgids against the local `/proc` and declared them all
/// lost on the first tick.
///
/// The reference inventory's `lab[01-05]` block was cited as an instance of
/// this until someone measured it on 2026-08-31 — those machines each have
/// `$HOME` on their own disk. The design does not rest on that example: the
/// scoping costs one path component and is the only thing that makes a shared
/// `$HOME` survivable if one ever appears, which is why `config check` reports
/// a shared home rather than assuming one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateRoot {
    base: String,
}

impl StateRoot {
    /// Builds the state root for a host, from its home directory and machine
    /// id.
    ///
    /// `home` is the probed remote `$HOME`, not a local one; the two differ
    /// whenever the login user does.
    #[must_use]
    pub fn new(home: &str, machine_id: &str) -> Self {
        let home = home.trim_end_matches('/');
        Self::under(&format!("{home}/.local/state/spacedeck"), machine_id)
    }

    /// Builds the state root under an explicitly chosen base directory.
    ///
    /// This is the escape hatch for the problem the design works around rather than
    /// solves: on a fleet with NFS home directories, pointing the base at local
    /// scratch (`/var/tmp/spacedeck`, a `/scratch/$USER`) is the *right* fix,
    /// and machine-id scoping is only the fallback that keeps a shared `$HOME`
    /// from being actively wrong. The machine id is appended either way, so an
    /// operator who points two hosts at one shared path does not silently
    /// recreate the bug.
    #[must_use]
    pub fn under(base: &str, machine_id: &str) -> Self {
        let base = base.trim_end_matches('/');
        let machine_id = machine_component(machine_id);
        Self {
            base: format!("{base}/{machine_id}"),
        }
    }

    /// The root path itself.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.base
    }

    /// Directory holding one job's paper trail.
    #[must_use]
    pub fn job_dir(&self, id: &JobId) -> String {
        format!("{}/jobs/{}", self.base, id)
    }

    /// The active index directory.
    #[must_use]
    pub fn active_dir(&self) -> String {
        format!("{}/{ACTIVE_DIR}", self.base)
    }

    /// One job's entry in the active index.
    #[must_use]
    pub fn active_entry(&self, id: &JobId) -> String {
        format!("{}/{ACTIVE_DIR}/{}", self.base, id)
    }

    /// The lease directory for slot `index`.
    #[must_use]
    pub fn slot_dir(&self, index: u32) -> String {
        format!("{}/slots/{index}", self.base)
    }

    /// Where reclaimed leases are moved before being examined.
    ///
    /// Reclaim is a rename rather than a delete: between reading a lease's
    /// owner and removing it, that owner may have released and a *new* job
    /// claimed the slot, and `rm -rf` would then destroy a live lease. After
    /// the rename the reclaimer holds the only reference and can check at
    /// leisure.
    #[must_use]
    pub fn tomb_dir(&self) -> String {
        format!("{}/tomb", self.base)
    }

    /// The idempotency-token directory for a token hash.
    #[must_use]
    pub fn token_dir(&self, hash: &str) -> String {
        format!("{}/tokens/{}", self.base, sanitise_component(hash))
    }

    /// Where a manifest's own record lives.
    #[must_use]
    pub fn manifest_dir(&self, manifest_id: &str) -> String {
        format!(
            "{}/manifests/{}",
            self.base,
            sanitise_component(manifest_id)
        )
    }

    /// The private lifecycle protocol marker for one job.
    #[must_use]
    pub fn lifecycle_version(&self, id: &JobId) -> String {
        format!("{}/lifecycle_version", self.job_dir(id))
    }

    /// The launch-owned controller's process id record for one job.
    #[must_use]
    pub fn controller_pid(&self, id: &JobId) -> String {
        format!("{}/controller_pgid", self.job_dir(id))
    }

    /// The private controller request path for one job.
    #[must_use]
    pub fn control_path(&self, id: &JobId) -> String {
        format!("{}/control", self.job_dir(id))
    }

    /// The bounded lifecycle event journal for one job.
    #[must_use]
    pub fn events_path(&self, id: &JobId) -> String {
        format!("{}/events.jsonl", self.job_dir(id))
    }

    /// The controller readiness marker for one job.
    #[must_use]
    pub fn controller_ready(&self, id: &JobId) -> String {
        format!("{}/controller_ready", self.job_dir(id))
    }

    /// The controller acknowledgement record for one job.
    #[must_use]
    pub fn control_ack(&self, id: &JobId) -> String {
        format!("{}/control_ack", self.job_dir(id))
    }

    /// The controller lifecycle state for one job.
    #[must_use]
    pub fn controller_state(&self, id: &JobId) -> String {
        format!("{}/controller_state", self.job_dir(id))
    }

    /// The marker written after the payload leader exits.
    #[must_use]
    pub fn payload_done(&self, id: &JobId) -> String {
        format!("{}/payload_done", self.job_dir(id))
    }
}

/// The state-root component for a machine id.
///
/// An id that is already a safe component is used as is, so every existing
/// root keeps its path. Sanitising is lossy (`node/a` and `node?a` both
/// become `node_a`), and two machines must never share a root, so an
/// id that sanitising changed also carries a digest of the original.
fn machine_component(machine_id: &str) -> String {
    use sha2::Digest as _;
    use std::fmt::Write as _;
    let cleaned = sanitise_component(machine_id);
    if cleaned == machine_id {
        return cleaned;
    }
    let digest = sha2::Sha256::digest(machine_id.as_bytes());
    let mut component = cleaned;
    component.push('-');
    for byte in &digest[..6] {
        let _ = write!(component, "{byte:02x}");
    }
    component
}

/// Reduces a string to something safe to use as one path component.
///
/// Machine ids and manifest names come from files and from users, and both end
/// up as directory names on every target. Replacing rather than rejecting keeps
/// an unusual-but-harmless machine id working.
fn sanitise_component(text: &str) -> String {
    let cleaned: String = text
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    // `.` and `..` are valid under that filter and are exactly the two names
    // that must not survive it.
    if cleaned.is_empty() || cleaned.chars().all(|c| c == '.') {
        "unknown".to_owned()
    } else {
        cleaned
    }
}

/// What a user-authored label (`tag`, `manifest`, `gang`) looks like once it
/// has been through the poll line, or `None` when nothing is left of it.
///
/// The poll script strips tabs, carriage returns and line feeds from each
/// label so none can forge a field boundary, and the parser trims each field.
/// Names are not validated, so a manifest called `"sweep "` or `"sweep\t"`
/// arrives as `sweep`. Anything that compares a poll label with a name it was
/// given has to put the name through this first, or a job of that manifest
/// reads as another manifest's — and a resume that skipped it on that
/// evidence placed its point a second time. Equal labels do not make equal
/// names: `"sweep "` and `"sweep"` share one, so a match is only a reason to
/// read `meta.json`, which carries the name verbatim.
#[must_use]
pub fn poll_label(raw: &str) -> Option<String> {
    let stripped: String = raw
        .chars()
        .filter(|c| !matches!(c, '\t' | '\r' | '\n'))
        .collect();
    let trimmed = stripped.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// One job as the poll script saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobObservation {
    /// Which job.
    pub id: JobId,
    /// The status file's contents.
    pub status: JobStatus,
    /// The recorded process-group id, if the payload got as far as writing one.
    pub pgid: Option<u32>,
    /// Whether *any* process still carries that pgid.
    ///
    /// Group membership, not the leader's existence: a `train.sh` ending in
    /// `tensorboard --logdir . &` outlives its leader, and a leader-keyed check
    /// freed the slot while the GPU was busy *and* made the survivor
    /// uncancellable.
    pub group_alive: bool,
    /// Whether the supervisor process is still there.
    ///
    /// This is what separates "the payload just exited and the supervisor is
    /// mid-write" from "nobody is left to write anything". Without it, a poll
    /// landing in that millisecond-wide window reports a healthy job as lost.
    pub supervisor_alive: bool,
    /// The recorded identity guard.
    pub start_key: Option<StartKey>,
    /// Coordinated manifest run identity from v2 metadata, when valid.
    pub run_id: Option<crate::run::RunId>,
    /// Why a v2 run identity could not be reported, if poll found a bad
    /// schema/run-id pair. Legacy v1 metadata leaves both run fields empty.
    pub run_id_error: Option<String>,
    /// The job's label, as the poll read it.
    ///
    /// Carried in the poll line rather than fetched, because fetching it is one
    /// round trip *per job* and the whole point of the poll is that a host
    /// costs the same whatever it is running. `jobs` used to read every
    /// job's `meta.json` to fill this column: sixteen jobs on a loopback host
    /// took 1.10 s against a 0.15 s baseline, and on a real link it is a round
    /// trip each.
    ///
    /// Empty for a job launched before the label had its own file, and for a
    /// job that never had one. The two are not distinguishable here; `job <id>`
    /// reads `meta.json` and can still tell them apart.
    pub tag: Option<String>,
    /// The manifest this job came from, as the poll read it.
    ///
    /// Here for the same reason as the label. `cancel --manifest` has to know
    /// which jobs belong to what, and reading `meta.json` per job to find out
    /// is one round trip each — fifty for a fifty-point sweep, on top of one
    /// per host.
    pub manifest: Option<String>,
    /// The gang this job is a rank of, as the poll read it.
    pub gang: Option<String>,
    /// Whether this job holds no capacity slot at all.
    ///
    /// A zero-slot job — a coordinator, an orchestrator, anything that uses a
    /// machine without occupying a card — takes no lease, so the `mkdir` mutex
    /// that stops slots being double-booked cannot see it. `limits.max_tenants`
    /// is the only cap on them, and counting them needs the poll to say which
    /// they are.
    pub tenant: bool,
    /// Why process liveness could not be established for this observation.
    ///
    /// A diagnostic belongs to this job only.  It never changes the recorded
    /// status or authorizes lease release, and a complete poll can still carry
    /// other jobs whose liveness was answered normally.
    pub liveness_error: Option<String>,
}

impl JobObservation {
    /// Applies the reconcile-on-read rules and returns the status a
    /// client should believe.
    ///
    /// `boot_id` is the target's boot id *now*.
    #[must_use]
    pub fn reconcile(&self, boot_id: &str) -> JobStatus {
        if self.status.is_terminal() {
            return self.status.clone();
        }
        // A boot boundary settles it outright: whatever that pgid names today,
        // it is not this job.
        if let Some(key) = &self.start_key
            && valid_boot_id(&key.boot_id)
            && valid_boot_id(boot_id)
            && key.boot_id != boot_id
        {
            return JobStatus::Lost;
        }
        // An uncertain probe is not evidence of a dead group.  Preserve the
        // target's raw state and let the caller surface the diagnostic.
        if self.liveness_error.is_some() {
            return self.status.clone();
        }
        // A job that has not yet recorded a process group has nothing to check.
        // Between the job directory appearing and the payload writing its pgid
        // there is a window where nothing is alive *yet* — and an earlier draft
        // called that `lost`, so every fresh submit briefly reported as
        // vanished to any client fast enough to look. `launching` is what that
        // window is called; the bounded timeout that turns a stuck launch into
        // `lost` is a separate, later judgement with a clock behind it.
        if self.pgid.is_none() && self.status == JobStatus::Launching {
            return JobStatus::Launching;
        }
        if self.group_alive {
            return self.status.clone();
        }
        // The group is gone. If the supervisor is alive it is about to write
        // the real answer — including the exit code, which guessing would
        // destroy — so leave the state alone for one more tick.
        if self.supervisor_alive {
            return self.status.clone();
        }
        JobStatus::Lost
    }
}

/// Whether a boot id is a usable observed boundary rather than an unavailable
/// placeholder from a target that could not read `/proc`.
pub(crate) fn valid_boot_id(boot_id: &str) -> bool {
    let boot_id = boot_id.trim();
    !boot_id.is_empty() && boot_id != "unknown"
}

/// A slice of one job's log, as `tail` and `logs` return it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LogSlice {
    /// The bytes read, with any trailing partial UTF-8 sequence held back.
    pub data: Vec<u8>,
    /// The offset a follower should ask for next.
    ///
    /// Bytes held back for being an incomplete character are *not* counted as
    /// consumed, so the next call returns them whole. A follower that split a
    /// multi-byte character would otherwise emit replacement characters into
    /// the middle of a line, and JSON output would carry them forever.
    pub next_offset: u64,
    /// The log's current size, so a caller knows how far behind it is.
    pub size: u64,
    /// The file's generation.
    ///
    /// Bumped when the supervisor trims the log at its cap, and when the
    /// payload truncates its own file. A follower whose generation is stale
    /// learns its offset is meaningless instead of reading garbage from the
    /// middle of a line.
    pub generation: u64,
}

impl LogSlice {
    /// Parses the log-read script's output.
    ///
    /// The payload is base64 because a log is arbitrary bytes: a training run
    /// that prints a progress bar, a `\r`, or a stray binary blob must survive
    /// the round trip, and a lossy UTF-8 conversion in the transport would
    /// silently rewrite it.
    ///
    /// # Errors
    ///
    /// [`JobError::MalformedPoll`] when the response is not the expected
    /// `key=value` set.
    pub fn parse(stdout: &str, offset: u64) -> Result<Self, JobError> {
        let mut generation = None;
        let mut size = None;
        let mut encoded = None;
        for line in stdout.lines() {
            let line = line.trim_end_matches(['\r', '\n']);
            if let Some(v) = line.strip_prefix("generation=") {
                if generation.is_some() {
                    return Err(JobError::MalformedPoll {
                        reason: "log slice repeats generation".to_owned(),
                    });
                }
                let value = v
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| JobError::MalformedPoll {
                        reason: format!("log slice has invalid generation {:?}", v.trim()),
                    })?;
                generation = Some(value);
            } else if let Some(v) = line.strip_prefix("size=") {
                if size.is_some() {
                    return Err(JobError::MalformedPoll {
                        reason: "log slice repeats size".to_owned(),
                    });
                }
                let value = v
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| JobError::MalformedPoll {
                        reason: format!("log slice has invalid size {:?}", v.trim()),
                    })?;
                size = Some(value);
            } else if let Some(v) = line.strip_prefix("data=") {
                if encoded.is_some() {
                    return Err(JobError::MalformedPoll {
                        reason: "log slice repeats data".to_owned(),
                    });
                }
                encoded = Some(v.trim());
            } else {
                return Err(JobError::MalformedPoll {
                    reason: format!("log slice has unexpected line {line:?}"),
                });
            }
        }

        let generation = generation.ok_or_else(|| JobError::MalformedPoll {
            reason: "log slice is missing generation".to_owned(),
        })?;
        let size = size.ok_or_else(|| JobError::MalformedPoll {
            reason: "log slice is missing size".to_owned(),
        })?;
        let encoded = encoded.ok_or_else(|| JobError::MalformedPoll {
            reason: "log slice is missing data".to_owned(),
        })?;
        let mut data = base64_decode(encoded).ok_or_else(|| JobError::MalformedPoll {
            reason: "log slice is not valid base64".to_owned(),
        })?;
        // An offset beyond the current size is a valid caught-up query. The
        // generation may have advanced between the request and this read, so
        // keep the caller's saturated cursor even when the synthetic response
        // cannot be represented as an in-range end. For an in-range offset,
        // however, the target must never claim bytes beyond its reported size.
        if offset <= size {
            let raw_end =
                offset
                    .checked_add(data.len() as u64)
                    .ok_or_else(|| JobError::MalformedPoll {
                        reason: "log slice offset overflows its reported size".to_owned(),
                    })?;
            if raw_end > size {
                return Err(JobError::MalformedPoll {
                    reason: format!(
                        "log slice ends at {raw_end}, past the reported log size {size}"
                    ),
                });
            }
        }
        let whole = complete_utf8_prefix(&data);
        data.truncate(whole);
        Ok(Self {
            // Saturating, and never past what the host said the file holds: a
            // follower asks again from `next_offset`, so an offset that wrapped
            // would restart the tail from byte zero and replay the whole log,
            // and one past the end would never converge. The offset is a
            // caller-supplied number on every face.
            next_offset: offset.saturating_add(whole as u64).min(size.max(offset)),
            data,
            size,
            generation,
        })
    }

    /// The slice as text, for the common case of a UTF-8 log.
    #[must_use]
    pub fn text(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.data)
    }
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.decode(text).ok()
}

/// The length of the longest prefix of `bytes` that is whole UTF-8.
///
/// Only the final few bytes can ever be an incomplete sequence, so this walks
/// backwards from the end rather than validating the whole slice.
fn complete_utf8_prefix(bytes: &[u8]) -> usize {
    match std::str::from_utf8(bytes) {
        Ok(_) => bytes.len(),
        Err(error) => {
            // A slice that is invalid *before* its tail is genuinely corrupt
            // rather than merely truncated, and holding bytes back would never
            // fix it — return everything and let the caller see it.
            if error.error_len().is_some() {
                bytes.len()
            } else {
                error.valid_up_to()
            }
        }
    }
}

/// The parsed result of one poll round trip against one host.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PollReport {
    /// The host's boot id at the time of the poll.
    pub boot_id: String,
    /// One entry per job in the active index.
    pub jobs: Vec<JobObservation>,
}

impl PollReport {
    /// Parses the poll script's output.
    ///
    /// Unknown leading tokens are skipped rather than fatal, so a newer script
    /// can report more without breaking an older client — the same rule the
    /// capability probe follows.
    ///
    /// # Errors
    ///
    /// [`JobError::MalformedPoll`] when a `job` line has too few fields, which
    /// means the script and this parser disagree and no useful guess exists.
    pub fn parse(stdout: &str) -> Result<Self, JobError> {
        let mut report = Self::default();
        for line in stdout.lines() {
            // Only line endings are stripped, never trailing tabs: the last
            // field is legitimately empty for a job that has not written its
            // start key yet, and trimming it away turns a well-formed line into
            // a parse error.
            let line = line.trim_end_matches(['\r', '\n']);
            if let Some(rest) = line.strip_prefix("boot_id\t") {
                rest.trim().clone_into(&mut report.boot_id);
                continue;
            }
            let Some(rest) = line.strip_prefix("job\t") else {
                continue;
            };
            let fields: Vec<&str> = rest.split('\t').collect();
            if fields.len() < 5 {
                return Err(JobError::MalformedPoll {
                    reason: format!("job line has {} fields, expected 5", fields.len()),
                });
            }
            let id = JobId::parse(fields[0])?;
            let status = JobStatus::parse(fields[1])?;
            let pgid = fields[2].trim().parse::<u32>().ok();
            let start_key = if fields[4].trim().is_empty() {
                None
            } else {
                StartKey::parse(fields[4]).ok()
            };
            // Field 3 packs the two liveness answers as `<group>,<supervisor>`
            // so that adding the second one did not renumber the fields an
            // older client reads.
            let (group_alive, supervisor_alive) = match fields[3].split_once(',') {
                Some((g, s)) => (g == "yes", s == "yes"),
                None => (fields[3] == "yes", false),
            };
            // Field 5 is newer than the four before it, so its absence is an
            // older script rather than a malformed line — the same
            // forward-compatibility rule the rest of this parser follows.
            // Fields 5 onward are all newer than the five before them, so an
            // absent one is an older script rather than a malformed line —
            // the forward-compatibility rule the rest of this parser follows.
            let optional = |index: usize| fields.get(index).and_then(|field| poll_label(field));
            let manifest = optional(5);
            let gang = optional(6);
            let tenant = fields.get(7).is_some_and(|f| f.trim() == "yes");
            // Keep the historical label position; appends its diagnostic
            // after this field. The writer strips label framing characters.
            let tag = optional(8);
            let liveness_error = fields.get(9).and_then(|field| {
                field
                    .trim()
                    .strip_prefix("liveness=unknown:")
                    .filter(|reason| !reason.is_empty())
                    .map(ToOwned::to_owned)
            });
            let (run_id, run_id_error) = parse_poll_run_identity(fields.get(10).copied());
            report.jobs.push(JobObservation {
                id,
                status,
                pgid,
                group_alive,
                supervisor_alive,
                start_key,
                run_id,
                run_id_error,
                tag,
                manifest,
                gang,
                tenant,
                liveness_error,
            });
        }
        Ok(report)
    }

    /// Parses the complete, counted poll protocol.
    ///
    /// Unlike [`Self::parse`], this decoder accepts only the current framing:
    /// one boot record first, ten legacy or eleven current fields on every job row, and one counted
    /// completion record last.  It is the only poll decoder that may be used
    /// with an exit-75 response; the generic command path must continue to
    /// reject that exit for ordinary commands.
    ///
    /// # Errors
    ///
    /// [`JobError::MalformedPoll`] when framing, fields, diagnostics, or the
    /// final row count are incomplete or inconsistent.
    pub fn parse_complete(stdout: &str) -> Result<Self, JobError> {
        if !stdout.ends_with('\n') {
            return Err(malformed_poll(
                "complete poll is missing its terminating newline",
            ));
        }
        let mut lines: Vec<&str> = stdout.split('\n').collect();
        if lines.last() == Some(&"") {
            lines.pop();
        }
        if lines.is_empty() || lines.iter().any(|line| line.is_empty()) {
            return Err(malformed_poll("complete poll is empty or has a blank line"));
        }

        let boot = lines[0]
            .strip_prefix("boot_id\t")
            .ok_or_else(|| malformed_poll("complete poll must begin with boot_id"))?;
        if boot.is_empty()
            || boot.contains('\t')
            || boot
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
        {
            return Err(malformed_poll("complete poll has an invalid boot id"));
        }
        let mut report = Self {
            boot_id: boot.to_owned(),
            jobs: Vec::new(),
        };
        let mut completed = None;
        for (index, line) in lines.iter().enumerate().skip(1) {
            if let Some(rest) = line.strip_prefix("job\t") {
                let fields: Vec<&str> = rest.split('\t').collect();
                if !matches!(fields.len(), 10 | 11) {
                    return Err(malformed_poll(format!(
                        "complete job line has {} fields, expected 10 or 11",
                        fields.len()
                    )));
                }
                report.jobs.push(parse_complete_job(&fields)?);
                continue;
            }
            let Some(rest) = line.strip_prefix("poll_complete\t") else {
                return Err(malformed_poll(format!(
                    "unexpected complete poll line {line:?}"
                )));
            };
            if completed.is_some() || index + 1 != lines.len() {
                return Err(malformed_poll("poll_complete is not the final frame"));
            }
            let count = parse_decimal(rest, "poll_complete count")?;
            completed = Some(count);
        }
        let count = completed.ok_or_else(|| malformed_poll("complete poll is missing footer"))?;
        if count != report.jobs.len() {
            return Err(malformed_poll(format!(
                "poll_complete count {count} does not match {} job rows",
                report.jobs.len()
            )));
        }
        Ok(report)
    }
}

/// The closed diagnostic vocabulary carried by a complete poll frame.
const POLL_LIVENESS_REASONS: &[&str] = &[
    "missing_process_group_id",
    "malformed_process_group_id",
    "process_group_liveness_unknown",
    "missing_supervisor_process_group_id",
    "malformed_supervisor_process_group_id",
    "supervisor_liveness_unknown",
    "malformed_start_key",
];

/// Decodes the optional run-identity field appended to the complete poll row.
/// Old poll scripts have no field and remain readable with an explicit
/// identity diagnostic. Current scripts distinguish legacy metadata from
/// malformed or incomplete v2 metadata explicitly.
fn parse_poll_run_identity(field: Option<&str>) -> (Option<crate::run::RunId>, Option<String>) {
    match field {
        None => (None, Some("poll omitted run identity".to_owned())),
        Some("legacy") => (None, None),
        Some("v2:") => (
            None,
            Some("coordinated metadata is missing run_id".to_owned()),
        ),
        Some("invalid") => (
            None,
            Some("job metadata schema/run_id pair is invalid".to_owned()),
        ),
        Some(value) => {
            let Some(raw) = value.strip_prefix("v2:") else {
                return (
                    None,
                    Some("poll reported malformed run identity".to_owned()),
                );
            };
            match crate::run::RunId::parse(raw) {
                Ok(run_id) => (Some(run_id), None),
                Err(_) => (
                    None,
                    Some("coordinated metadata has invalid run_id".to_owned()),
                ),
            }
        }
    }
}

fn malformed_poll(reason: impl Into<String>) -> JobError {
    JobError::MalformedPoll {
        reason: reason.into(),
    }
}

fn parse_decimal(text: &str, field: &str) -> Result<usize, JobError> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(malformed_poll(format!("{field} is not a decimal integer")));
    }
    text.parse::<usize>()
        .map_err(|_| malformed_poll(format!("{field} overflows usize")))
}

fn parse_complete_job(fields: &[&str]) -> Result<JobObservation, JobError> {
    let id = JobId::parse(fields[0])?;
    let status = if fields[1] == fields[1].trim() {
        JobStatus::parse(fields[1])?
    } else {
        return Err(malformed_poll("job status has surrounding whitespace"));
    };

    let pgid = if fields[2].is_empty() {
        None
    } else {
        if fields[2].starts_with('0') || !fields[2].bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(malformed_poll("job process-group id is malformed"));
        }
        let value = fields[2]
            .parse::<u32>()
            .map_err(|_| malformed_poll("job process-group id overflows u32"))?;
        if value == 0 {
            return Err(malformed_poll("job process-group id is zero"));
        }
        Some(value)
    };

    let (group_alive, supervisor_alive) = match fields[3] {
        "yes,yes" => (true, true),
        "yes,no" => (true, false),
        "no,yes" => (false, true),
        "no,no" => (false, false),
        _ => return Err(malformed_poll("job liveness booleans are malformed")),
    };

    let start_key = if fields[4].is_empty() {
        None
    } else {
        if fields[4] != fields[4].trim()
            || fields[4].chars().any(char::is_control)
            || !fields[4].contains(' ')
        {
            return Err(malformed_poll("job start key is malformed"));
        }
        let key = StartKey::parse(fields[4])?;
        if key.boot_id.is_empty() {
            return Err(malformed_poll("job start key has no boot id"));
        }
        if !fields[4].split_once(' ').is_some_and(|(_, ticks)| {
            !ticks.is_empty() && ticks.bytes().all(|byte| byte.is_ascii_digit())
        }) {
            return Err(malformed_poll("job start key has malformed start time"));
        }
        Some(key)
    };

    let manifest = poll_label(fields[5]);
    let gang = poll_label(fields[6]);
    let tenant = match fields[7] {
        "yes" => true,
        "no" => false,
        _ => return Err(malformed_poll("job tenant field is malformed")),
    };
    let liveness_error = match fields[9] {
        "liveness=ok" => None,
        value => {
            let reason = value
                .strip_prefix("liveness=unknown:")
                .filter(|reason| POLL_LIVENESS_REASONS.contains(reason))
                .ok_or_else(|| malformed_poll("job liveness diagnostic is not closed"))?;
            if (group_alive, supervisor_alive) != (true, true) {
                return Err(malformed_poll(
                    "unknown liveness must use conservative yes,yes booleans",
                ));
            }
            if status.is_terminal() {
                return Err(malformed_poll(
                    "terminal job cannot carry an unknown liveness diagnostic",
                ));
            }
            Some((*reason).to_owned())
        }
    };
    let (run_id, run_id_error) = parse_poll_run_identity(fields.get(10).copied());

    Ok(JobObservation {
        id,
        status,
        pgid,
        group_alive,
        supervisor_alive,
        start_key,
        run_id,
        run_id_error,
        tag: poll_label(fields[8]),
        manifest,
        gang,
        tenant,
        liveness_error,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn an_offset_at_the_top_of_the_range_does_not_wrap_the_next_one() {
        use base64::Engine as _;

        // The offset is a caller-supplied number on every face — a query
        // string on HTTP, a tool argument on MCP, a flag on the CLI. In a
        // release build `offset + whole` wraps, and a wrapped `next_offset`
        // sends the follower back to byte zero to replay the whole log.
        let data = base64::engine::general_purpose::STANDARD.encode("abc");
        let stdout = format!("generation=1\nsize=3\ndata={data}\n");
        let slice = LogSlice::parse(&stdout, u64::MAX).unwrap();
        assert!(
            slice.next_offset >= u64::MAX - 3,
            "the offset wrapped: {}",
            slice.next_offset
        );

        // And the ordinary case still advances by exactly what arrived, and
        // never past what the host said the file holds.
        let slice = LogSlice::parse(&stdout, 0).unwrap();
        assert_eq!(slice.next_offset, 3);
    }

    #[test]
    fn a_log_slice_requires_each_versioned_wire_field() {
        use base64::Engine as _;

        let encoded = base64::engine::general_purpose::STANDARD.encode("abc");
        for (label, stdout) in [
            ("generation", format!("size=3\ndata={encoded}\n")),
            ("size", format!("generation=1\ndata={encoded}\n")),
            ("data", "generation=1\nsize=3\n".to_owned()),
        ] {
            let error = LogSlice::parse(&stdout, 0).unwrap_err();
            assert!(
                error.to_string().contains(&format!("missing {label}")),
                "{error}"
            );
        }
    }

    #[test]
    fn a_log_slice_rejects_invalid_or_duplicate_wire_fields() {
        use base64::Engine as _;

        let encoded = base64::engine::general_purpose::STANDARD.encode("abc");
        for stdout in [
            format!("generation=bad\nsize=3\ndata={encoded}\n"),
            format!("generation=1\nsize=bad\ndata={encoded}\n"),
            format!("generation=1\ngeneration=2\nsize=3\ndata={encoded}\n"),
            format!("generation=1\nsize=3\nsize=3\ndata={encoded}\n"),
            format!("generation=1\nsize=3\ndata={encoded}\ndata={encoded}\n"),
            format!("generation=1\nsize=3\nextra=yes\ndata={encoded}\n"),
        ] {
            assert!(
                LogSlice::parse(&stdout, 0).is_err(),
                "accepted malformed log slice: {stdout:?}"
            );
        }
    }

    #[test]
    fn a_log_slice_rejects_bytes_past_the_reported_size() {
        use base64::Engine as _;

        let encoded = base64::engine::general_purpose::STANDARD.encode("abc");
        let error =
            LogSlice::parse(&format!("generation=1\nsize=2\ndata={encoded}\n"), 0).unwrap_err();
        assert!(error.to_string().contains("past the reported log size"));
    }

    #[test]
    fn an_id_carries_the_moment_it_was_minted() {
        // Measured against a real job's own record: `spacedeck job` read
        // `began 2026-09-02T15:49:44Z` from the target for this id, and the
        // id alone says the same thing without asking anybody.
        let id = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").unwrap();
        let ms = id.submitted_at_ms().unwrap();
        assert_eq!(ms, 1_788_364_184_338);

        // And the ordering the type claims is the ordering of those moments,
        // which is the whole reason job ids are ULIDs rather than random.
        let later = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ1").unwrap();
        assert!(later > id);
    }

    #[test]
    fn an_id_that_cannot_be_decoded_says_so_rather_than_guessing() {
        // `parse` admits the four letters Crockford excludes, because refusing
        // a minted id would be the worse failure. So this case is reachable,
        // and the answer is "unknown" rather than a plausible wrong number.
        let id = JobId::parse("sd-01IIIIIIIIIIIIIIIIIIIIIIII").unwrap();
        assert_eq!(id.submitted_at_ms(), None);
        assert_eq!(id.age_seconds(1_788_450_584_000), None);
    }

    #[test]
    fn an_age_is_measured_from_a_moment_the_caller_supplies() {
        let id = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").unwrap();
        let minted = id.submitted_at_ms().unwrap();
        assert_eq!(id.age_seconds(minted), Some(0));
        assert_eq!(id.age_seconds(minted + 90_000), Some(90));

        // Clocks on a fleet disagree. An id minted by a host running a second
        // ahead of this one must render as new, not as a job from the future.
        assert_eq!(id.age_seconds(minted - 5_000), Some(0));
    }

    #[test]
    fn a_span_steps_up_its_unit_rather_than_growing_digits() {
        assert_eq!(short_span(0), "0s");
        assert_eq!(short_span(59), "59s");
        assert_eq!(short_span(60), "1m");
        assert_eq!(short_span(3599), "59m");
        assert_eq!(short_span(3600), "1h");
        assert_eq!(short_span(86_399), "23h");
        assert_eq!(short_span(86_400), "1d");
        assert_eq!(short_span(86_400 * 400), "400d");
    }

    #[test]
    fn a_job_id_round_trips() {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        assert_eq!(id.as_str(), "sd-01JTESTTESTTESTTESTTESTTES");
        assert_eq!(id.to_string(), "sd-01JTESTTESTTESTTESTTESTTES");
    }

    #[test]
    fn a_traversal_attempt_is_not_a_job_id() {
        // This is the reason `parse` exists: the id becomes a path component on
        // every target, and ids arrive from agents and HTTP requests.
        for text in [
            "../../etc/passwd",
            "sd-../../etc",
            "sd-",
            "sd-01jtesttesttesttesttesttе",
            "01JTESTTESTTESTTESTTESTTE",
            "sd-01JTEST",
            "sd-01JTESTTESTTESTTESTTESTTES/../x",
        ] {
            assert!(JobId::parse(text).is_err(), "accepted {text:?}");
        }
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_minted_id_parses() {
        let id = JobId::mint();
        assert_eq!(JobId::parse(id.as_str()).unwrap(), id);
    }

    #[test]
    fn statuses_round_trip_through_their_file_form() {
        for status in [
            JobStatus::Launching,
            JobStatus::Running,
            JobStatus::Exited(0),
            JobStatus::Exited(42),
            JobStatus::Exited(-1),
            JobStatus::Killing,
            JobStatus::Killed,
            JobStatus::Unkillable,
            JobStatus::Lost,
        ] {
            let text = status.to_string();
            assert_eq!(JobStatus::parse(&text).unwrap(), status, "{text}");
        }
    }

    #[test]
    fn an_unkillable_job_still_holds_its_slot() {
        // The process is in D state on a wedged GPU context. Handing the card
        // to the next job would double-book a card that is visibly busy.
        assert!(JobStatus::Unkillable.holds_slots());
        assert!(JobStatus::Unkillable.is_terminal());
        assert!(!JobStatus::Lost.holds_slots());
    }

    #[test]
    fn the_state_root_is_scoped_by_machine_id() {
        let a = StateRoot::new("/home/user", "1111");
        let b = StateRoot::new("/home/user", "2222");
        assert_ne!(a.slot_dir(0), b.slot_dir(0));
        assert_eq!(
            a.path(),
            "/home/user/.local/state/spacedeck/1111",
            "the layout is a contract other tools read"
        );
    }

    #[test]
    fn a_hostile_machine_id_cannot_escape_the_state_root() {
        // The property that matters is that the machine id stays *one* path
        // component: `..` as a substring is harmless, `/` is not.
        let root = StateRoot::new("/home/user", "../../../tmp/evil");
        let component = root
            .path()
            .strip_prefix("/home/user/.local/state/spacedeck/")
            .expect("the root keeps its prefix");
        assert!(!component.contains('/'), "{component}");
        assert!(
            StateRoot::new("/home/a", "..")
                .path()
                .starts_with("/home/a/.local/state/spacedeck/unknown-"),
            "{}",
            StateRoot::new("/home/a", "..").path()
        );
    }

    /// Sanitising is lossy, so two ids it would merge keep separate roots;
    /// an id it leaves alone keeps exactly the path it always had.
    #[test]
    fn machine_ids_that_sanitise_alike_keep_separate_roots() {
        let slash = StateRoot::new("/home/a", "node/a");
        let query = StateRoot::new("/home/a", "node?a");
        let plain = StateRoot::new("/home/a", "node_a");
        assert_ne!(slash.path(), query.path());
        assert_ne!(slash.path(), plain.path());
        assert_eq!(plain.path(), "/home/a/.local/state/spacedeck/node_a");
        assert!(
            slash
                .path()
                .starts_with("/home/a/.local/state/spacedeck/node_a-"),
            "{}",
            slash.path()
        );
        assert_eq!(slash.path(), StateRoot::new("/home/a", "node/a").path());
    }

    #[test]
    fn a_trailing_slash_on_home_does_not_double_up() {
        assert_eq!(
            StateRoot::new("/home/user/", "m").path(),
            "/home/user/.local/state/spacedeck/m"
        );
    }

    #[test]
    fn a_poll_report_parses() {
        let out = "boot_id\tabc-123\n\
                   job\tsd-01JTESTTESTTESTTESTTESTTES\trunning\t4711\tyes,yes\tabc-123 9988\n\
                   job\tsd-01JTESTTESTTESTTESTTESTTEF\texited:3\t4712\tno,no\tabc-123 9989\n";
        let report = PollReport::parse(out).unwrap();
        assert_eq!(report.boot_id, "abc-123");
        assert_eq!(report.jobs.len(), 2);
        assert_eq!(report.jobs[0].pgid, Some(4711));
        assert!(report.jobs[0].group_alive);
        assert_eq!(report.jobs[1].status, JobStatus::Exited(3));
        assert_eq!(report.jobs[0].start_key.as_ref().unwrap().start_time, 9988);
    }

    #[test]
    fn a_running_job_whose_host_rebooted_reconciles_to_lost() {
        let observation = JobObservation {
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            status: JobStatus::Running,
            pgid: Some(4711),
            group_alive: true,
            supervisor_alive: true,
            start_key: Some(StartKey {
                boot_id: "old-boot".to_owned(),
                start_time: 1,
            }),
            run_id: None,
            run_id_error: None,
            tag: None,
            manifest: None,
            gang: None,
            tenant: false,
            liveness_error: None,
        };
        // Alive *and* supervised, yet still lost: whatever holds pgid 4711
        // after a reboot, it is not this job. Signalling it would kill a
        // stranger's process group.
        assert_eq!(observation.reconcile("new-boot"), JobStatus::Lost);
    }

    #[test]
    fn a_job_that_has_not_recorded_a_pgid_yet_is_launching_and_not_lost() {
        // The launch window: the job directory exists, the payload has not yet
        // written its pgid, and nothing is alive to find. Calling that `lost`
        // made every fresh submit report as vanished to a fast reader — found
        // by the chaos suite under parallel load, where the window widens.
        let observation = JobObservation {
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            status: JobStatus::Launching,
            pgid: None,
            group_alive: false,
            supervisor_alive: false,
            start_key: None,
            run_id: None,
            run_id_error: None,
            tag: None,
            manifest: None,
            gang: None,
            tenant: false,
            liveness_error: None,
        };
        assert_eq!(observation.reconcile("boot"), JobStatus::Launching);
    }

    #[test]
    fn a_dead_group_with_a_live_supervisor_is_left_alone_for_one_tick() {
        let observation = JobObservation {
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            status: JobStatus::Running,
            pgid: Some(4711),
            group_alive: false,
            supervisor_alive: true,
            start_key: Some(StartKey {
                boot_id: "boot".to_owned(),
                start_time: 1,
            }),
            run_id: None,
            run_id_error: None,
            tag: None,
            manifest: None,
            gang: None,
            tenant: false,
            liveness_error: None,
        };
        // The supervisor is between `wait` returning and the status write.
        // Calling this lost would replace a real exit code with a guess.
        assert_eq!(observation.reconcile("boot"), JobStatus::Running);
    }

    #[test]
    fn a_dead_group_with_no_supervisor_is_lost() {
        let observation = JobObservation {
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            status: JobStatus::Running,
            pgid: Some(4711),
            group_alive: false,
            supervisor_alive: false,
            start_key: Some(StartKey {
                boot_id: "boot".to_owned(),
                start_time: 1,
            }),
            run_id: None,
            run_id_error: None,
            tag: None,
            manifest: None,
            gang: None,
            tenant: false,
            liveness_error: None,
        };
        assert_eq!(observation.reconcile("boot"), JobStatus::Lost);
    }

    #[test]
    fn a_terminal_status_is_never_second_guessed() {
        let observation = JobObservation {
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            status: JobStatus::Exited(7),
            pgid: Some(4711),
            group_alive: false,
            supervisor_alive: false,
            start_key: Some(StartKey {
                boot_id: "old".to_owned(),
                start_time: 1,
            }),
            run_id: None,
            run_id_error: None,
            tag: None,
            manifest: None,
            gang: None,
            tenant: false,
            liveness_error: None,
        };
        // Even across a reboot: the job finished and said what it returned.
        assert_eq!(observation.reconcile("new"), JobStatus::Exited(7));
    }

    #[test]
    fn a_poll_line_from_an_older_script_still_parses() {
        let out = "job\tsd-01JTESTTESTTESTTESTTESTTES\trunning\t4711\tyes\t\n";
        let report = PollReport::parse(out).unwrap();
        assert!(report.jobs[0].group_alive);
        assert!(!report.jobs[0].supervisor_alive);
        assert!(report.jobs[0].start_key.is_none());
        assert!(report.jobs[0].liveness_error.is_none());
    }

    #[test]
    fn a_truncated_poll_line_is_an_error_rather_than_a_guess() {
        let out = "job\tsd-01JTESTTESTTESTTESTTESTTES\trunning\n";
        assert!(matches!(
            PollReport::parse(out),
            Err(JobError::MalformedPoll { .. })
        ));
    }

    #[test]
    fn an_unknown_liveness_keeps_raw_status_after_boot_validation() {
        let observation = JobObservation {
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            status: JobStatus::Running,
            pgid: None,
            group_alive: true,
            supervisor_alive: true,
            start_key: Some(StartKey {
                boot_id: "boot".to_owned(),
                start_time: 1,
            }),
            run_id: None,
            run_id_error: None,
            tag: None,
            manifest: None,
            gang: None,
            tenant: false,
            liveness_error: Some("missing_process_group_id".to_owned()),
        };
        assert_eq!(observation.reconcile("boot"), JobStatus::Running);
        assert_eq!(observation.reconcile("unknown"), JobStatus::Running);
        assert_eq!(observation.reconcile("other-boot"), JobStatus::Lost);

        let terminal = JobObservation {
            status: JobStatus::Exited(0),
            liveness_error: Some("missing_process_group_id".to_owned()),
            ..observation
        };
        assert_eq!(terminal.reconcile("other-boot"), JobStatus::Exited(0));
    }

    #[test]
    fn complete_poll_requires_counted_current_rows() {
        let id = "sd-01JTESTTESTTESTTESTTESTTES";
        let out = format!(
            "boot_id\tboot\n\
             job\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\t\
             liveness=unknown:process_group_liveness_unknown\n\
             poll_complete\t1\n"
        );
        let report = PollReport::parse_complete(&out).unwrap();
        assert_eq!(report.jobs.len(), 1);
        assert_eq!(
            report.jobs[0].liveness_error.as_deref(),
            Some("process_group_liveness_unknown")
        );
        assert_eq!(report.jobs[0].reconcile("boot"), JobStatus::Running);

        for malformed in [
            out.replace("poll_complete\t1", "poll_complete\t2"),
            out.replace("poll_complete\t1\n", ""),
            format!("{out}tail\n"),
            out.trim_end_matches('\n').to_owned(),
            out.replace("boot_id\tboot", "boot_id\t boot"),
            out.replace("boot_id\tboot\n", "boot_id\tboot\nboot_id\tother\n"),
            format!(
                "boot_id\tboot\npoll_complete\t1\n\
                 job\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\t\
                 liveness=ok\n"
            ),
            out.replace("poll_complete\t1", "poll_complete\t1x"),
            out.replace(
                "poll_complete\t1",
                "poll_complete\t999999999999999999999999999999",
            ),
            out.replace("\njob\t", "\n\njob\t"),
            out.replace(
                "liveness=unknown:process_group_liveness_unknown",
                "liveness=unknown:made_up",
            ),
            out.replace("yes,yes", "yes,no"),
        ] {
            assert!(
                matches!(
                    PollReport::parse_complete(&malformed),
                    Err(JobError::MalformedPoll { .. })
                ),
                "accepted malformed poll: {malformed:?}"
            );
        }
    }

    #[test]
    fn complete_poll_carries_valid_run_ids_and_diagnoses_bad_v2_identity() {
        let id = "sd-01JTESTTESTTESTTESTTESTTES";
        let run = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let parse = |identity: &str| {
            PollReport::parse_complete(&format!(
                "boot_id\tboot\njob\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\tliveness=ok\t{identity}\npoll_complete\t1\n"
            ))
            .unwrap()
            .jobs
            .remove(0)
        };

        let legacy = parse("legacy");
        assert!(legacy.run_id.is_none());
        assert!(legacy.run_id_error.is_none());

        let coordinated = parse(&format!("v2:{run}"));
        assert_eq!(
            coordinated.run_id.as_ref().map(crate::run::RunId::as_str),
            Some(run)
        );
        assert!(coordinated.run_id_error.is_none());

        for identity in ["v2:", "v2:invalid", "invalid", "unexpected"] {
            let invalid = parse(identity);
            assert!(invalid.run_id.is_none(), "{identity}");
            assert!(invalid.run_id_error.is_some(), "{identity}");
        }

        // A ten-field response from an older poll script remains readable but
        // cannot silently identify a coordinated run as legacy.
        let old = PollReport::parse_complete(&format!(
            "boot_id\tboot\njob\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\tliveness=ok\npoll_complete\t1\n"
        ))
        .unwrap();
        assert!(old.jobs[0].run_id.is_none());
        assert_eq!(
            old.jobs[0].run_id_error.as_deref(),
            Some("poll omitted run identity")
        );
    }

    #[test]
    fn meta_json_round_trips() {
        let meta = JobMeta {
            schema: crate::contract::SCHEMA.to_owned(),
            run_id: None,
            job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            manifest_id: Some("ppo-sweep".to_owned()),
            gang_id: None,
            rank: None,
            tag: Some("ppo-s0".to_owned()),
            host: "queue1".to_owned(),
            owner: "alice".to_owned(),
            submitted_at: "2026-08-19T10:00:00Z".to_owned(),
            slots: vec!["/home/a/.local/state/spacedeck/m/slots/0".to_owned()],
            log_cap_bytes: 268_435_456,
            axes: BTreeMap::from([("seed".to_owned(), "0".to_owned())]),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        };
        let text = serde_json::to_string(&meta).unwrap();
        assert_eq!(serde_json::from_str::<JobMeta>(&text).unwrap(), meta);
        assert!(
            !text.contains("gang_id"),
            "absent fields stay out of the file"
        );
        assert!(
            !text.contains("workflow"),
            "ordinary job metadata stays free of workflow attribution"
        );
        assert!(!text.contains("run_id"), "legacy metadata shape stays v1");
        assert!(meta.is_supported_version());
    }

    #[test]
    fn coordinated_meta_uses_v2_and_requires_a_run_id() {
        let run_id = crate::run::RunId::parse(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();
        let meta = JobMeta {
            schema: crate::contract::SCHEMA.to_owned(),
            run_id: None,
            job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            manifest_id: Some("ppo-sweep".to_owned()),
            gang_id: None,
            rank: None,
            tag: None,
            host: "queue1".to_owned(),
            owner: "alice".to_owned(),
            submitted_at: "2026-08-19T10:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 268_435_456,
            axes: BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        }
        .with_run_id(run_id.clone());

        assert_eq!(meta.schema, JOB_META_V2_SCHEMA);
        assert_eq!(meta.run_id.as_ref(), Some(&run_id));
        assert!(meta.is_supported_version());
        let text = serde_json::to_string(&meta).unwrap();
        assert!(text.contains("\"schema\":\"spacedeck/job-v2\""));
        assert!(text.contains(&format!("\"run_id\":\"{}\"", run_id.as_str())));
        assert_eq!(serde_json::from_str::<JobMeta>(&text).unwrap(), meta);

        let mut missing_run = meta.clone();
        missing_run.run_id = None;
        assert!(!missing_run.is_supported_version());

        let mut legacy_with_run = meta;
        legacy_with_run.schema = crate::contract::SCHEMA.to_owned();
        assert!(!legacy_with_run.is_supported_version());
    }

    fn journal_id() -> JobId {
        JobId::parse("sd-01JTESTTESTTESTTESTTESTTJA").unwrap()
    }

    fn journal_line(event: &str, job: &str) -> String {
        format!(r#"{{"schema":"{LIFECYCLE_EVENT_SCHEMA}","event":"{event}","job_id":"{job}"}}"#)
    }

    #[test]
    fn lifecycle_journal_keeps_file_order() {
        let id = journal_id();
        let text = [
            journal_line("supervisor_started", id.as_str()),
            journal_line("payload_started", id.as_str()),
            journal_line("status_written", id.as_str()),
        ]
        .join("\n");
        let journal = LifecycleJournal::parse(&text, &id);
        assert_eq!(journal.skipped, 0);
        assert_eq!(
            journal
                .events
                .iter()
                .map(|e| e.event.as_str())
                .collect::<Vec<_>>(),
            ["supervisor_started", "payload_started", "status_written"]
        );
        assert!(
            journal
                .events
                .iter()
                .all(|e| e.schema == LIFECYCLE_EVENT_SCHEMA)
        );
    }

    #[test]
    fn lifecycle_journal_counts_garbage_and_foreign_lines_as_skipped() {
        let id = journal_id();
        let text = format!(
            "{}\nnot json at all\n{{\"schema\":\"x\"}}\n{}\n\n{}\n",
            journal_line("supervisor_started", id.as_str()),
            journal_line("payload_started", "sd-01JTESTTESTTESTTESTTESTTZA"),
            journal_line("status_written", id.as_str()),
        );
        let journal = LifecycleJournal::parse(&text, &id);
        // One unparsable line, one object without an event, one line for
        // another job; the blank line is not a line.
        assert_eq!(journal.skipped, 3, "{journal:?}");
        assert_eq!(
            journal
                .events
                .iter()
                .map(|e| e.event.as_str())
                .collect::<Vec<_>>(),
            ["supervisor_started", "status_written"]
        );
    }

    #[test]
    fn lifecycle_journal_keeps_an_unknown_schema_verbatim() {
        let id = journal_id();
        let text = format!(
            r#"{{"schema":"spacedeck/lifecycle-v9","event":"warp_engaged","job_id":"{}"}}"#,
            id.as_str()
        );
        let journal = LifecycleJournal::parse(&text, &id);
        assert_eq!(journal.skipped, 0);
        assert_eq!(
            journal.events,
            vec![LifecycleEvent {
                event: "warp_engaged".to_owned(),
                schema: "spacedeck/lifecycle-v9".to_owned(),
            }]
        );
    }

    #[test]
    fn lifecycle_journal_reads_only_the_last_cap_lines() {
        let id = journal_id();
        let text = (0..LIFECYCLE_EVENT_CAP_LINES + 10)
            .map(|n| journal_line(&format!("e{n}"), id.as_str()))
            .collect::<Vec<_>>()
            .join("\n");
        let journal = LifecycleJournal::parse(&text, &id);
        assert_eq!(journal.events.len(), LIFECYCLE_EVENT_CAP_LINES);
        assert_eq!(journal.skipped, 0);
        assert_eq!(journal.events[0].event, "e10");
        assert_eq!(
            journal.events.last().unwrap().event,
            format!("e{}", LIFECYCLE_EVENT_CAP_LINES + 9)
        );
    }

    #[test]
    fn lifecycle_journal_window_matches_a_whole_file_scan() {
        // The window is taken from the end of the text; it must keep exactly
        // what the earlier collect-everything-then-slice reading kept,
        // including blank, padded, CRLF, garbage and foreign lines.
        fn whole_file_scan(text: &str, id: &JobId) -> LifecycleJournal {
            let lines: Vec<&str> = text
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .collect();
            let window = lines.len().saturating_sub(LIFECYCLE_EVENT_CAP_LINES);
            let mut journal = LifecycleJournal::default();
            for line in &lines[window..] {
                match parse_lifecycle_line(line, id) {
                    Some(event) => journal.events.push(event),
                    None => journal.skipped += 1,
                }
            }
            journal
        }
        let id = journal_id();
        for count in [
            0,
            1,
            LIFECYCLE_EVENT_CAP_LINES - 1,
            LIFECYCLE_EVENT_CAP_LINES,
            700,
        ] {
            let mut text = String::new();
            for n in 0..count {
                let own = journal_line(&format!("e{n}"), id.as_str());
                match n % 7 {
                    0 => text.push_str("\n   \n"),
                    1 => text.push_str("not json\n"),
                    2 => {
                        let foreign =
                            journal_line(&format!("x{n}"), "sd-01JTESTTESTTESTTESTTESTTZA");
                        text.push_str(&foreign);
                        text.push('\n');
                    }
                    3 => {
                        text.push_str("  ");
                        text.push_str(&own);
                        text.push_str("\r\n");
                    }
                    _ => {
                        text.push_str(&own);
                        text.push('\n');
                    }
                }
            }
            text.push_str("  \n");
            let journal = LifecycleJournal::parse(&text, &id);
            assert_eq!(journal, whole_file_scan(&text, &id), "{count} lines");
            assert!(journal.events.len() + journal.skipped <= LIFECYCLE_EVENT_CAP_LINES);
        }
    }

    #[test]
    fn lifecycle_journal_of_nothing_is_empty() {
        let journal = LifecycleJournal::parse("", &journal_id());
        assert_eq!(journal, LifecycleJournal::default());
        let text = serde_json::to_string(&journal).unwrap();
        assert_eq!(text, r#"{"events":[],"skipped":0}"#);
        let back: LifecycleJournal = serde_json::from_str("{}").unwrap();
        assert_eq!(back, journal);
    }
}
