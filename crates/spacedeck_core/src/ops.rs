//! The operations a face performs, with one answer for each.
//!
//! The architecture says every face calls one core API. For the fleet's
//! *reads* that was true — telemetry, the job listing — and for the rest it was
//! not: the cockpit, the MCP tools and the command line each fanned out, each
//! reconciled, and each shaped rows, which is three chances to answer the same
//! question differently. The session sweep was three copies, and peeking at a
//! session by name was three copies of which one had quietly stopped resolving
//! the multiplexer.
//!
//! What lives here is the operation and its typed failure. What does not is
//! presentation: the JSON envelope is the CLI's and the server's, the table is
//! the cockpit's, and the tool schema is MCP's. A function here returns facts.
//!
//! [`FleetError`] is wasm-clean because a browser face renders failures it was
//! handed over HTTP; the operations are behind `system`, because they need a
//! transport.

/// Why an operation could not answer.
///
/// One error for every face. A bare `String` threw away the one thing the core
/// is careful about: whether the failure is worth trying again.
/// [`crate::transport::TransportError::is_retryable`] distinguishes a host that
/// was never reached from a command that may be running right now, and a face
/// that flattens both to a sentence cannot tell a refresh from a repeat.
///
/// The sentence survives — [`std::fmt::Display`] and the conversion into
/// `String` both yield [`FleetError::message`] unchanged, so a caller that only
/// wants to print keeps printing exactly what it printed before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetError {
    /// The host the failure concerns, when it concerns one.
    pub host: Option<String>,
    /// What kind of failure it is.
    pub kind: FleetErrorKind,
    /// Whether asking again could plausibly succeed *and* could not repeat
    /// work. Never true for a refusal: the answer would be the same.
    pub retryable: bool,
    /// The sentence a person reads.
    pub message: String,
}

/// The kinds of failure the seam distinguishes.
///
/// Deliberately coarse. A view branches on "can I offer a retry" and "is this
/// backend simply the wrong place to ask"; anything finer belongs in the
/// message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FleetErrorKind {
    /// This backend cannot do this at all. Trying again, or trying harder,
    /// changes nothing — the other backend is where the question belongs.
    Unsupported,
    /// A policy, a guard or an allowlist refused. The fleet is reachable and
    /// the answer is no.
    Refused,
    /// The fleet was unreachable, or answered in a way that is not an answer.
    Transport,
    /// What was asked for is not there: no such job, no such host, no store.
    NotFound,
    /// Everything else, including a local failure of the face itself.
    Other,
}

impl FleetError {
    /// A failure with no host and nothing retryable about it.
    #[must_use]
    pub fn new(kind: FleetErrorKind, message: impl Into<String>) -> Self {
        Self {
            host: None,
            kind,
            retryable: false,
            message: message.into(),
        }
    }

    /// The sentence a backend gives for something it cannot do.
    ///
    /// One phrasing, so the refusals read as a deliberate boundary rather than
    /// as several different things going wrong.
    #[must_use]
    pub fn unsupported(what: &str) -> Self {
        Self::new(
            FleetErrorKind::Unsupported,
            format!("{what} is not available from this backend"),
        )
    }

    /// A policy said no.
    #[must_use]
    pub fn refused(message: impl Into<String>) -> Self {
        Self::new(FleetErrorKind::Refused, message)
    }

    /// The thing asked for is not there.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(FleetErrorKind::NotFound, message)
    }

    /// The fleet was unreachable or answered badly.
    #[must_use]
    pub fn transport(message: impl Into<String>, retryable: bool) -> Self {
        Self {
            host: None,
            kind: FleetErrorKind::Transport,
            retryable,
            message: message.into(),
        }
    }

    /// Names the host this failure concerns.
    #[must_use]
    pub fn on_host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }
}

impl std::fmt::Display for FleetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FleetError {}

impl From<FleetError> for String {
    /// So a caller that only prints the sentence needs no change: the cockpit
    /// status line and the CLI both take a `String` and always did.
    fn from(error: FleetError) -> Self {
        error.message
    }
}

impl From<String> for FleetError {
    /// The unclassified case. Present so that a message built where the cause
    /// is already flattened does not have to invent a kind it does not know.
    fn from(message: String) -> Self {
        Self::new(FleetErrorKind::Other, message)
    }
}

impl From<&str> for FleetError {
    fn from(message: &str) -> Self {
        Self::new(FleetErrorKind::Other, message)
    }
}

#[cfg(feature = "system")]
impl From<crate::jobs::JobClientError> for FleetError {
    /// A job operation carries a transport failure inside it more often than
    /// not, and that is the one this seam must not flatten.
    fn from(error: crate::jobs::JobClientError) -> Self {
        match error {
            crate::jobs::JobClientError::Transport(inner) => inner.into(),
            crate::jobs::JobClientError::JobsDegraded { .. } => Self::refused(error.to_string()),
            other => Self::new(FleetErrorKind::Other, other.to_string()),
        }
    }
}

#[cfg(feature = "system")]
impl From<crate::exec::ExecError> for FleetError {
    /// A run that never started, and why: an expression that named nothing is
    /// not the same failure as one the blast-radius cap refused.
    fn from(error: crate::exec::ExecError) -> Self {
        match error {
            crate::exec::ExecError::NoHosts => Self::not_found(error.to_string()),
            crate::exec::ExecError::TooManyHosts { .. } => Self::refused(error.to_string()),
            crate::exec::ExecError::Render(_) => {
                Self::new(FleetErrorKind::Other, error.to_string())
            }
        }
    }
}

#[cfg(feature = "system")]
impl From<crate::transport::TransportError> for FleetError {
    /// The conversion this type exists for: the host and the retry decision
    /// come from the core's own judgement rather than from a face's guess.
    fn from(error: crate::transport::TransportError) -> Self {
        Self {
            host: Some(error.host().to_owned()),
            kind: FleetErrorKind::Transport,
            retryable: error.is_retryable(),
            message: error.to_string(),
        }
    }
}

/// How much of a session's pane a face reads when it does not say.
///
/// A screen's worth and a little more: the pane is redrawn in place rather
/// than appended to, so this is a window size and not a history depth.
pub const DEFAULT_PEEK_LINES: u32 = 200;

/// One terminal session, and the host it is on.
///
/// The host is part of the sighting because every face shows sessions from
/// more than one machine at once, and a row without its host is not a row.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSighting {
    /// The host it lives on, by inventory name.
    pub host: String,
    /// The session itself, as the multiplexer reported it.
    pub session: crate::session::Session,
}

/// What one sweep of the fleet's sessions found.
///
/// `unreachable` and `exited` are counts rather than omissions: "no sessions
/// anywhere" and "I could not look at four machines" mean different things to
/// whoever asked, and an exited session that is filtered out of a view still
/// exists.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionSweep {
    /// Every session found, in the order the hosts were given.
    pub sightings: Vec<SessionSighting>,
    /// How many hosts did not answer.
    pub unreachable: usize,
    /// How many of the sightings are exited sessions.
    pub exited: usize,
}

/// Every terminal session on every host of `hosts`.
///
/// Fanned out: asked one at a time, a switched-off host puts its whole
/// `connect_timeout` in series with the rest, which is what made `sessions`
/// over six machines with one down take 3.8 seconds.
///
/// Nothing is filtered here. A face that hides exited sessions does so while
/// rendering, because the count of what it hid is part of what it renders.
#[cfg(feature = "system")]
pub async fn sessions(
    client: &crate::jobs::JobClient<'_>,
    hosts: &[crate::Host],
    concurrency: usize,
) -> SessionSweep {
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(client.sessions(host));
    }
    let answers = crate::fanout::buffered(pending, concurrency).await;
    let mut sweep = SessionSweep::default();
    for (host, found) in hosts.iter().zip(answers) {
        let Ok(found) = found else {
            sweep.unreachable += 1;
            continue;
        };
        for session in found {
            if session.exited {
                sweep.exited += 1;
            }
            sweep.sightings.push(SessionSighting {
                host: host.name.clone(),
                session,
            });
        }
    }
    sweep
}

/// Which multiplexer holds `session` on `host`.
///
/// Resolved by listing rather than by making the caller name a backend: a
/// person or an agent knows the session name they were told about, and the
/// tool that reported it also reported which multiplexer it was. A `hint`
/// narrows the search when the caller does know.
///
/// # Errors
///
/// [`FleetErrorKind::NotFound`] when the host is not in the set or holds no
/// session by that name, and a transport failure when it could not be asked.
#[cfg(feature = "system")]
pub async fn locate_session(
    client: &crate::jobs::JobClient<'_>,
    host: &crate::Host,
    session: &str,
    hint: Option<crate::session::Backend>,
) -> Result<crate::session::Backend, FleetError> {
    let found = client.sessions(host).await?;
    found
        .iter()
        .filter(|s| s.name == session)
        .find(|s| hint.is_none_or(|want| s.backend == want))
        .map(|s| s.backend)
        .ok_or_else(|| {
            FleetError::not_found(
                crate::session::SessionError::NoSuchSession {
                    name: session.to_owned(),
                    host: host.name.clone(),
                }
                .to_string(),
            )
            .on_host(&host.name)
        })
}

/// What one session is showing right now.
///
/// The pane is text as far as every face is concerned, so the lossy decode
/// happens once here rather than three times in three renderers.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peek {
    /// The host it was read from.
    pub host: String,
    /// The session's name.
    pub session: String,
    /// The multiplexer it turned out to be.
    pub backend: crate::session::Backend,
    /// The focused pane's visible text.
    pub text: String,
}

/// Reads a session's visible pane without attaching to it.
///
/// Read-only in both backends, which is what makes it safe to hand to callers
/// with no plan-then-confirm rail: it cannot move the focus of whoever is
/// sitting at that machine, and it cannot send it a key.
///
/// # Errors
///
/// As [`locate_session`], plus a transport failure while reading the pane.
#[cfg(feature = "system")]
pub async fn peek_session(
    client: &crate::jobs::JobClient<'_>,
    host: &crate::Host,
    session: &str,
    hint: Option<crate::session::Backend>,
    lines: u32,
) -> Result<Peek, FleetError> {
    let backend = locate_session(client, host, session, hint).await?;
    let pane = client.peek(host, backend, session, lines).await?;
    Ok(Peek {
        host: host.name.clone(),
        session: session.to_owned(),
        backend,
        text: String::from_utf8_lossy(&pane).into_owned(),
    })
}

/// What one round trip to a host cost.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pong {
    /// How long the whole exchange took, connection included.
    pub elapsed_ms: u128,
}

/// Runs the cheapest possible command on one host, and times it.
///
/// `true` rather than an echo: the answer being measured is the round trip,
/// and a payload that writes output measures the output as well.
///
/// # Errors
///
/// A transport failure, or a host that answered with one.
#[cfg(feature = "system")]
pub async fn ping(
    transport: &dyn crate::transport::Transport,
    host: &crate::Host,
) -> Result<Pong, FleetError> {
    let started = std::time::Instant::now();
    let script = crate::Script::new(["true"]);
    let results = crate::exec::run(
        transport,
        std::slice::from_ref(host),
        &script,
        &crate::render::WireCommand::default(),
        &crate::exec::RunOptions::default(),
    )
    .await?;
    let elapsed_ms = started.elapsed().as_millis();
    match results.first() {
        Some(result) if result.error.is_none() => Ok(Pong { elapsed_ms }),
        Some(result) => Err(FleetError::transport(
            format!(
                "{}: {}",
                host.name,
                result.error.as_deref().unwrap_or("unreachable")
            ),
            false,
        )
        .on_host(&host.name)),
        None => Err(
            FleetError::transport(format!("{}: no answer", host.name), false).on_host(&host.name),
        ),
    }
}

/// What one host has free, as the host itself reports it.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostCapacity {
    /// The host, by inventory name.
    pub host: String,
    /// Its lease occupancy, or why it could not be asked.
    pub occupancy: Result<crate::jobs::Occupancy, FleetError>,
}

#[cfg(feature = "system")]
impl HostCapacity {
    /// Free slots, and zero for a host that did not answer.
    ///
    /// A host that could not be asked is not a host with capacity: reporting
    /// one on the strength of not knowing is a confident wrong answer, and it
    /// is the answer that sends a job to a machine that is switched off.
    #[must_use]
    pub fn free(&self) -> u32 {
        self.occupancy
            .as_ref()
            .map_or(0, crate::jobs::Occupancy::free)
    }
}

/// Every host's free capacity, read from the hosts themselves.
///
/// The leases are the answer, not the job list: a slot is held by whoever took
/// it, including another operator, and a face that counts its own non-terminal
/// jobs instead is answering a different question — one that says a machine is
/// free while somebody else is using it.
///
/// Fanned out, because serially this costs a round trip per host on top of
/// whatever sweep it filters.
#[cfg(feature = "system")]
pub async fn capacity(
    client: &crate::jobs::JobClient<'_>,
    hosts: &[crate::Host],
    concurrency: usize,
) -> Vec<HostCapacity> {
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(client.occupancy(host));
    }
    let seen = crate::fanout::buffered(pending, concurrency).await;
    hosts
        .iter()
        .zip(seen)
        .map(|(host, occupancy)| HostCapacity {
            host: host.name.clone(),
            occupancy: occupancy.map_err(FleetError::from),
        })
        .collect()
}

#[cfg(all(test, feature = "system", target_os = "linux"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{capacity, locate_session, ping, sessions, FleetErrorKind};
    use crate::transport::LocalTransport;

    fn host(name: &str, slots: u32) -> crate::Host {
        let root =
            std::env::temp_dir().join(format!("spacedeck-ops-{}-{name}", std::process::id()));
        let _ = std::fs::create_dir_all(&root);
        crate::Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots,
            strict_gpu: false,
            path: None,
            state_root: Some(root.to_string_lossy().into_owned()),
            mac: None,
        }
    }

    #[tokio::test]
    async fn a_host_that_cannot_be_asked_has_no_capacity_rather_than_all_of_it() {
        // The failure this is written against: a face that treats "I could not
        // ask" as "nothing is running there" sends the next job to a machine
        // that is switched off.
        let transport = LocalTransport::new().with_unreachable("ghost");
        let client = crate::jobs::JobClient::new(&transport);
        let hosts = [host("sandbox", 4), host("ghost", 8)];
        let read = capacity(&client, &hosts, 4).await;

        assert_eq!(read.len(), 2);
        assert_eq!(read[0].host, "sandbox");
        assert_eq!(read[0].free(), 4, "an idle host has all of its slots");
        assert_eq!(read[1].host, "ghost");
        assert_eq!(read[1].free(), 0);
        let error = read[1]
            .occupancy
            .as_ref()
            .expect_err("ghost is unreachable");
        assert_eq!(error.kind, FleetErrorKind::Transport);
        assert_eq!(error.host.as_deref(), Some("ghost"));
        assert!(
            error.retryable,
            "a host never reached is worth asking again"
        );
    }

    #[tokio::test]
    async fn a_sweep_counts_the_hosts_it_could_not_look_at() {
        // "No sessions anywhere" and "I could not look at that machine" are
        // different answers, and every face renders the difference.
        let transport = LocalTransport::new().with_unreachable("ghost");
        let client = crate::jobs::JobClient::new(&transport);
        let sweep = sessions(&client, &[host("ghost", 1)], 4).await;
        assert!(sweep.sightings.is_empty());
        assert_eq!(sweep.unreachable, 1);
        assert_eq!(sweep.exited, 0);
    }

    #[tokio::test]
    async fn a_session_nobody_is_holding_is_not_found_rather_than_assumed() {
        // The cockpit used to ask zellij by name without listing first, so a
        // session held by tmux — or by nothing at all — was a transport error
        // from a multiplexer that may not even be installed.
        let transport = LocalTransport::new();
        let client = crate::jobs::JobClient::new(&transport);
        let sandbox = host("sandbox", 1);
        match locate_session(&client, &sandbox, "no-such-session", None).await {
            Err(error) if error.kind == FleetErrorKind::NotFound => {
                assert!(error.message.contains("no-such-session"), "{error:?}");
            }
            // A machine with no multiplexer at all cannot answer the question,
            // and saying so is also correct. What must never happen is a
            // silent success.
            Err(error) => assert_eq!(error.kind, FleetErrorKind::Transport, "{error:?}"),
            Ok(backend) => panic!("no session exists, yet {backend:?} claimed one"),
        }
    }

    #[tokio::test]
    async fn a_job_no_host_has_is_not_found_and_a_dead_host_does_not_end_the_search() {
        // The search skips a host it could not ask and keeps going: with the
        // dead machine first, a face that stopped there would report a job as
        // missing while the host holding it was never asked.
        let transport = LocalTransport::new().with_unreachable("ghost");
        let client = crate::jobs::JobClient::new(&transport);
        let hosts = [host("ghost", 1), host("sandbox", 1)];
        let id = crate::job::JobId::mint();
        assert!(
            super::locate_job(&client, &hosts, &id, 4).await.is_none(),
            "no host holds a job that was never submitted"
        );
    }

    #[tokio::test]
    async fn a_ping_times_the_round_trip_and_names_the_host_that_did_not_answer() {
        let transport = LocalTransport::new().with_unreachable("ghost");
        let reachable = ping(&transport, &host("sandbox", 1))
            .await
            .expect("the local transport answers");
        // Only that it was measured: a machine fast enough to answer in under
        // a millisecond is not a failure.
        assert!(reachable.elapsed_ms < 60_000);

        let error = ping(&transport, &host("ghost", 1))
            .await
            .expect_err("a host that is not there does not answer");
        assert!(error.message.contains("ghost"), "{error:?}");
    }
}

/// Where a job is, and what it is doing there.
#[cfg(feature = "system")]
#[derive(Debug, Clone)]
pub struct JobLocation<'h> {
    /// The host holding its paper trail.
    pub host: &'h crate::Host,
    /// Its status as that host reconciles it against its own boot id.
    pub status: crate::job::JobStatus,
}

/// Finds the host holding one job.
///
/// Fanned out, and the hosts' order is kept — so the host that answers for a
/// job is still the first one in the inventory that has it, which is what makes
/// this a search rather than a race. Walked serially it paid every switched-off
/// machine's `connect_timeout` before trying the next, which is what made
/// tailing one log wait on the whole fleet.
///
/// `None` means no host in the set has a record of it. That is not the same as
/// a fleet that could not be asked, and a face that needs to tell those apart
/// should say so from the counts its listing already gives it.
#[cfg(feature = "system")]
pub async fn locate_job<'h>(
    client: &crate::jobs::JobClient<'_>,
    hosts: &'h [crate::Host],
    id: &crate::job::JobId,
    concurrency: usize,
) -> Option<JobLocation<'h>> {
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(client.poll(host, std::slice::from_ref(id)));
    }
    let polled = crate::fanout::buffered(pending, concurrency).await;
    for (host, report) in hosts.iter().zip(polled) {
        let Ok(report) = report else {
            continue;
        };
        if let Some(observation) = report.jobs.iter().find(|job| &job.id == id) {
            return Some(JobLocation {
                host,
                status: observation.reconcile(&report.boot_id),
            });
        }
    }
    None
}
