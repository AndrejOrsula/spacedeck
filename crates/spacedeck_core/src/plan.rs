//! Plan tokens: the plan-then-confirm rail behind every mutating verb.
//!
//! An agent asks for something destructive, gets back the fully expanded plan
//! and a one-shot token, and has to call again with that token to execute. The
//! round trip is where a human — or the agent's own second thought — gets to
//! read what is about to happen.
//!
//! # What a token actually promises
//!
//! It pins the **expansion**: which jobs, which command strings, which caps, and
//! a bounded lifetime. It deliberately does *not* pin placement for a submit,
//! because placement is recomputed at drain time by design. Somebody approving
//! "12 jobs on queue1–8" is approving the job set, and the plan text says so in
//! those words rather than implying host-level approval it cannot keep.
//!
//! # Why tokens live on disk
//!
//! `spacedeck mcp --stdio` is one process per conversation. A token held in
//! memory would not survive the process that minted it, so the confirm step
//! would have to happen inside a single session — which is exactly the
//! constraint a human reviewing a plan should not be under. On disk, beside the
//! audit log, a plan can be approved minutes later or by a different face
//! entirely, and it can be revoked.
//!
//! The store is a directory of one file per token, not a single file, so two
//! concurrent faces cannot lose each other's writes, and consuming a token is a
//! `remove_file` — atomic, and therefore genuinely one-shot.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// How long a minted plan stays valid.
///
/// Long enough for a human to read a twelve-job plan and answer, short enough
/// that an approval cannot be banked and spent against a fleet that has since
/// changed underneath it.
pub const DEFAULT_TTL_SECS: u64 = 900;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// A plan awaiting confirmation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    /// Contract version.
    pub schema: String,
    /// The token itself — the id and the secret are the same string, because a
    /// plan is not a capability worth stealing separately from the file it
    /// lives in.
    pub token: String,
    /// Which verb this plan is for. A token minted for `run` cannot confirm a
    /// `submit`.
    pub action: String,
    /// Human-readable expansion: exactly what will happen, in words.
    pub summary: String,
    /// The hosts the expansion resolved to at mint time.
    pub hosts: Vec<String>,
    /// The verb's own arguments, opaque here and interpreted by the caller.
    pub payload: serde_json::Value,
    /// Unix seconds when this was minted.
    pub minted_at: u64,
    /// Unix seconds after which it is refused.
    pub expires_at: u64,
}

impl Plan {
    /// Whether this plan is past its lifetime, given the current time.
    #[must_use]
    pub fn is_expired(&self, now: u64) -> bool {
        now >= self.expires_at
    }
}

/// Errors from the plan store.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    /// No such token, or it has already been spent.
    ///
    /// The two are deliberately one error: a token is one-shot, so "already
    /// used" and "never existed" are the same answer to the only question that
    /// matters — this call is not authorised.
    #[error("plan token {token:?} is unknown, already used, or revoked")]
    Unknown {
        /// The token that was offered.
        token: String,
    },
    /// The token was valid but is past its lifetime.
    #[error("plan token {token:?} expired; make the plan again and re-read it")]
    Expired {
        /// The token that was offered.
        token: String,
    },
    /// The token was minted for a different verb.
    #[error("plan token {token:?} was minted for {minted_for:?}, not {offered_for:?}")]
    WrongAction {
        /// The token that was offered.
        token: String,
        /// What it was minted for.
        minted_for: String,
        /// What it was offered for.
        offered_for: String,
    },
    /// The store could not be read or written.
    #[error("cannot use the plan store at {path}: {message}")]
    Io {
        /// Where the store is.
        path: String,
        /// The operating system's message.
        message: String,
    },
}

/// A directory of pending plans.
#[derive(Debug, Clone)]
pub struct PlanStore {
    dir: PathBuf,
}

impl PlanStore {
    /// Opens a store at an explicit directory.
    #[must_use]
    pub fn at(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// The conventional location, beside the audit log.
    #[must_use]
    pub fn default_path() -> Option<PathBuf> {
        crate::audit::AuditLog::default_path()
            .and_then(|p| p.parent().map(Path::to_path_buf))
            .map(|p| p.join("plans"))
    }

    /// Opens the conventional store, if a home directory can be determined.
    #[must_use]
    pub fn discover() -> Option<Self> {
        Self::default_path().map(Self::at)
    }

    /// Where this store keeps its files.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.dir
    }

    fn file(&self, token: &str) -> Result<PathBuf, PlanError> {
        // A token becomes a filename, so it is validated rather than trusted:
        // these arrive from agents and from HTTP requests, and `../../` is the
        // obvious thing to send.
        let usable = !token.is_empty()
            && token.len() <= 64
            && token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        if !usable {
            return Err(PlanError::Unknown {
                token: token.to_owned(),
            });
        }
        Ok(self.dir.join(format!("{token}.json")))
    }

    /// Mints a plan and stores it, returning the stored record.
    ///
    /// # Errors
    ///
    /// [`PlanError::Io`] when the store cannot be written.
    #[cfg(feature = "system")]
    pub fn mint(
        &self,
        action: &str,
        summary: &str,
        hosts: &[String],
        payload: serde_json::Value,
        ttl_secs: u64,
        now: u64,
    ) -> Result<Plan, PlanError> {
        let plan = Plan {
            schema: crate::contract::SCHEMA.to_owned(),
            token: mint_token(),
            action: action.to_owned(),
            summary: summary.to_owned(),
            hosts: hosts.to_vec(),
            payload,
            minted_at: now,
            expires_at: now.saturating_add(ttl_secs),
        };
        let path = self.file(&plan.token)?;
        let io = |e: std::io::Error| PlanError::Io {
            path: self.dir.display().to_string(),
            message: e.to_string(),
        };
        crate::statedir::create_private_dir(&self.dir).map_err(io)?;
        let body = serde_json::to_string(&plan).map_err(|e| PlanError::Io {
            path: self.dir.display().to_string(),
            message: e.to_string(),
        })?;
        // Owner-only: a pending plan is the full payload of a mutating call —
        // the command, the hosts, the manifest — sitting on disk until someone
        // confirms it. On a shared `$HOME`, which the reference inventory has,
        // the ambient umask made that readable by every other account.
        {
            use std::io::Write as _;

            let mut file = crate::statedir::open_private(&path, false).map_err(io)?;
            file.write_all(body.as_bytes()).map_err(io)?;
        }
        Ok(plan)
    }

    /// Reads a plan without spending it.
    ///
    /// # Errors
    ///
    /// [`PlanError::Unknown`] or [`PlanError::Expired`].
    pub fn peek(&self, token: &str, now: u64) -> Result<Plan, PlanError> {
        let path = self.file(token)?;
        let body = std::fs::read_to_string(&path).map_err(|_| PlanError::Unknown {
            token: token.to_owned(),
        })?;
        let plan: Plan = serde_json::from_str(&body).map_err(|_| PlanError::Unknown {
            token: token.to_owned(),
        })?;
        if plan.is_expired(now) {
            return Err(PlanError::Expired {
                token: token.to_owned(),
            });
        }
        Ok(plan)
    }

    /// Spends a plan: reads it, checks it, and removes it.
    ///
    /// The removal happens *before* the caller acts, and that ordering is the
    /// point. A token spent after a successful action would let a crash between
    /// action and cleanup leave a live token for work already done — and the
    /// retry would do it twice.
    ///
    /// # Errors
    ///
    /// [`PlanError::Unknown`], [`PlanError::Expired`] or
    /// [`PlanError::WrongAction`].
    pub fn consume(&self, token: &str, action: &str, now: u64) -> Result<Plan, PlanError> {
        let plan = self.peek(token, now)?;
        if plan.action != action {
            return Err(PlanError::WrongAction {
                token: token.to_owned(),
                minted_for: plan.action,
                offered_for: action.to_owned(),
            });
        }
        let path = self.file(token)?;
        std::fs::remove_file(&path).map_err(|_| PlanError::Unknown {
            token: token.to_owned(),
        })?;
        Ok(plan)
    }

    /// Removes a plan without using it.
    ///
    /// # Errors
    ///
    /// [`PlanError::Unknown`] when there is nothing to revoke.
    pub fn revoke(&self, token: &str) -> Result<(), PlanError> {
        let path = self.file(token)?;
        std::fs::remove_file(path).map_err(|_| PlanError::Unknown {
            token: token.to_owned(),
        })
    }

    /// Every plan still pending, expired ones removed on the way.
    ///
    /// Garbage collection happens here rather than on a timer because there is
    /// no daemon to run a timer in, and a store nobody lists is a store nobody
    /// is filling either.
    ///
    /// # Errors
    ///
    /// [`PlanError::Io`] when the directory cannot be read.
    pub fn pending(&self, now: u64) -> Result<Vec<Plan>, PlanError> {
        // A store that has never been written to is empty, not broken.
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(body) = std::fs::read_to_string(&path) else {
                continue;
            };
            let Ok(plan) = serde_json::from_str::<Plan>(&body) else {
                continue;
            };
            if plan.is_expired(now) {
                let _ = std::fs::remove_file(&path);
                continue;
            }
            out.push(plan);
        }
        out.sort_by_key(|plan| plan.minted_at);
        Ok(out)
    }
}

#[must_use]
/// One mutating call, as the gate reads it.
///
/// The fields are what a person needs to approve the call and what a token has
/// to be bound to, which are the same list.
#[derive(Debug, Clone)]
pub struct Gate<'a> {
    /// Which face is asking.
    pub face: crate::audit::Face,
    /// The verb, as it appears in the audit trail and in the token's scope.
    pub action: &'a str,
    /// A token from a previous plan, if this is the confirming call.
    pub token: Option<&'a str>,
    /// One line a person reads before approving.
    pub summary: &'a str,
    /// The host-set expression, as written.
    pub on: &'a str,
    /// The verb's arguments, in the same shape the completed record uses.
    pub argv: Vec<String>,
    /// The resolved host names.
    pub hosts: &'a [String],
    /// The payload the token is bound to, so a token cannot authorise a
    /// different call.
    pub payload: serde_json::Value,
}

/// What the gate decided, with the record the caller should append.
///
/// The record comes back rather than being written here because a face may
/// have more to say about who is calling — the server names the MCP client on
/// every entry — and because a core function that writes to the audit log as a
/// side effect is one a test cannot run without a state directory.
#[derive(Debug, Clone)]
pub enum Gated {
    /// The caller may proceed: it presented a valid token, or the blast radius
    /// is inside `autoconfirm_max_hosts`.
    Proceed {
        /// The record to append, or `None` when the call autoconfirmed and the
        /// face writes its own completed record afterwards.
        ///
        /// Boxed like the other variant's: an `AuditEntry` is large, and a
        /// caller matching on this enum should not carry that size on the
        /// common path.
        entry: Option<Box<crate::audit::AuditEntry>>,
    },
    /// The caller must read the plan and call again with the token.
    Confirm {
        /// The plan-only record to append.
        entry: Box<crate::audit::AuditEntry>,
        /// The minted plan.
        plan: Box<Plan>,
    },
}

/// Errors the gate itself raises.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GateError {
    /// The token is unknown, spent, expired, or minted for another verb.
    #[error(transparent)]
    Token(#[from] PlanError),
    /// The token was valid but was minted for a different call.
    ///
    /// Spent either way: a token offered for the wrong call must not stay
    /// usable, or a caller can try variations until one is accepted, which is
    /// the opposite of what one-shot is for.
    #[error(
        "plan token {token:?} was minted for a different {action}: it approved {approved} \
         host(s) and other arguments, and this call has {asked} host(s). The token is now \
         spent; call {action} again without one to get a plan for what you actually want to do"
    )]
    WrongCall {
        /// The token that was offered.
        token: String,
        /// The verb.
        action: String,
        /// How many hosts the plan approved.
        approved: usize,
        /// How many hosts this call names.
        asked: usize,
    },
}

/// The plan-then-confirm rail, for every face.
///
/// One function rather than one per face, because the parts that are easy to
/// leave out are the parts that matter: that a token authorises *this plan*
/// rather than the verb in general, that it is spent even when it is refused,
/// and that the plan-only record carries the same identifying fields a
/// completed one does.
///
/// # Errors
///
/// [`GateError::Token`] for a token that is unknown, spent, expired or minted
/// for another verb, [`GateError::WrongCall`] for one minted for a different
/// call, and [`GateError::Token`] wrapping [`PlanError::Io`] when the store
/// cannot be written.
#[cfg(feature = "system")]
pub fn check(
    store: &PlanStore,
    request: &Gate<'_>,
    autoconfirm_max_hosts: usize,
    now: u64,
) -> Result<Gated, GateError> {
    if let Some(token) = request.token {
        let plan = store.consume(token, request.action, now)?;

        // The token authorises *this plan*, not the verb in general. Only the
        // action and the one-shot rule were checked once, so a token minted for
        // `run ["echo","hi"]` on forty hosts executed `run ["rm","-rf","/data"]`
        // on forty hosts — the rail exists so a person reads what will happen,
        // and a token that authorises anything makes the reading pointless.
        if plan.hosts != request.hosts || plan.payload != request.payload {
            return Err(GateError::WrongCall {
                token: token.to_owned(),
                action: request.action.to_owned(),
                approved: plan.hosts.len(),
                asked: request.hosts.len(),
            });
        }

        return Ok(Gated::Proceed {
            entry: Some(Box::new(
                crate::audit::AuditEntry::new(request.face, request.action)
                    .on(request.on)
                    .hosts(plan.hosts.clone())
                    .argv(request.argv.clone()),
            )),
        });
    }

    // Host count alone, never command content: "this looks read-only" is not
    // machine-classifiable, and `curl … | sh` reads like a fetch.
    if may_autoconfirm(request.hosts.len(), autoconfirm_max_hosts) {
        return Ok(Gated::Proceed { entry: None });
    }

    let plan = store.mint(
        request.action,
        request.summary,
        request.hosts,
        request.payload.clone(),
        DEFAULT_TTL_SECS,
        now,
    )?;
    // The same identifying fields a completed record carries. A plan-only
    // record used to hold `hosts` and `plan_only` and nothing else — no `on`,
    // no `argv` — so the trail could say that somebody looked but not what
    // they looked at.
    let entry = crate::audit::AuditEntry::new(request.face, request.action)
        .on(request.on)
        .hosts(request.hosts.to_vec())
        .argv(request.argv.clone())
        .plan_only();
    Ok(Gated::Confirm {
        entry: Box::new(entry),
        plan: Box::new(plan),
    })
}

/// Whether a call may skip the confirmation round trip.
///
/// Scoped by **host count alone**, deliberately. "This command is read-only" is
/// not machine-classifiable — `curl … | sh` is a read-only-looking string — so
/// command content never widens the exemption, however harmless it looks.
#[must_use]
pub fn may_autoconfirm(host_count: usize, autoconfirm_max_hosts: usize) -> bool {
    host_count <= autoconfirm_max_hosts
}

/// A fresh plan token.
///
/// A ULID, minted rather than derived. The previous version hashed the action,
/// the current second and the payload, which made two plans minted in the same
/// second for the same action and payload share a token — and therefore share
/// a file, since the token names it. `mint` writes that file unconditionally,
/// so the first plan was silently overwritten and the surviving token then
/// authorised the *other* plan's hosts: the host set is a field of the record,
/// not of the material the hash was taken over. The `sync` gate's payload omits
/// hosts entirely, so this was reachable rather than theoretical.
///
/// Not a secret even now: the token names a file in the operator's own state
/// directory, and anything that can read that directory can already run the
/// CLI. What it has to be is unique, which is what a ULID is for — and it is
/// the same primitive a job id and a supervision token already use, so there is
/// no new dependency and no second answer to "how does this project mint an
/// identifier".
///
/// Behind `system` because minting needs randomness: `ulid` reaches `getrandom`,
/// which refuses to build for `wasm32-unknown-unknown` without a chosen backend.
/// A browser reads and confirms plans it was handed; it never mints one.
#[cfg(feature = "system")]
#[must_use]
fn mint_token() -> String {
    format!("plan-{}", ulid::Ulid::generate())
}

/// The current time in Unix seconds.
#[must_use]
pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

// Every test here mints, and minting is behind `system` because it needs
// randomness. The wasm build takes neither the feature nor the tests; CI and
// the pre-commit hooks run `--all-features`, so nothing is skipped where it
// would be missed.
#[cfg(all(test, feature = "system"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn store(name: &str) -> PlanStore {
        let dir =
            std::env::temp_dir().join(format!("spacedeck-plans-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        PlanStore::at(dir)
    }

    fn mint(store: &PlanStore, action: &str, now: u64) -> Plan {
        store
            .mint(
                action,
                "12 jobs on queue1-8",
                &["queue1".to_owned()],
                serde_json::json!({"manifest": "sweep"}),
                DEFAULT_TTL_SECS,
                now,
            )
            .unwrap()
    }

    #[test]
    fn a_plan_survives_the_process_that_minted_it() {
        // The reason the store is on disk: `mcp --stdio` is one process per
        // conversation, and a human reading a plan should not have to answer
        // inside it.
        let store = store("survives");
        let plan = mint(&store, "submit", 1000);
        let reopened = PlanStore::at(store.path());
        assert_eq!(reopened.peek(&plan.token, 1001).unwrap(), plan);
    }

    #[test]
    fn a_token_can_only_be_spent_once() {
        let store = store("once");
        let plan = mint(&store, "submit", 1000);
        assert!(store.consume(&plan.token, "submit", 1001).is_ok());
        assert!(matches!(
            store.consume(&plan.token, "submit", 1002),
            Err(PlanError::Unknown { .. })
        ));
    }

    #[test]
    fn a_token_minted_for_one_verb_cannot_confirm_another() {
        // Otherwise a human approving a `run` has approved a `submit`.
        let store = store("verbs");
        let plan = mint(&store, "run", 1000);
        assert!(matches!(
            store.consume(&plan.token, "submit", 1001),
            Err(PlanError::WrongAction { .. })
        ));
        // And the refusal must not have spent it.
        assert!(store.consume(&plan.token, "run", 1002).is_ok());
    }

    #[test]
    fn an_expired_token_is_refused_and_swept_up() {
        let store = store("expiry");
        let plan = mint(&store, "submit", 1000);
        let after = 1000 + DEFAULT_TTL_SECS;
        assert!(matches!(
            store.consume(&plan.token, "submit", after),
            Err(PlanError::Expired { .. })
        ));
        assert!(store.pending(after).unwrap().is_empty());
    }

    #[test]
    fn a_revoked_token_is_gone() {
        let store = store("revoke");
        let plan = mint(&store, "submit", 1000);
        store.revoke(&plan.token).unwrap();
        assert!(matches!(
            store.consume(&plan.token, "submit", 1001),
            Err(PlanError::Unknown { .. })
        ));
    }

    #[test]
    fn a_token_that_is_a_path_is_not_a_token() {
        // Tokens arrive from agents and from HTTP requests, and they become
        // filenames.
        let store = store("traversal");
        for hostile in [
            "../../etc/passwd",
            "plan-../x",
            "",
            "a/b",
            "plan with spaces",
            &"x".repeat(65),
        ] {
            assert!(
                matches!(store.peek(hostile, 1), Err(PlanError::Unknown { .. })),
                "accepted {hostile:?}"
            );
        }
    }

    #[test]
    fn two_plans_minted_in_the_same_second_are_distinct() {
        let store = store("collision");
        let one = store
            .mint("run", "a", &[], serde_json::json!({"n": 1}), 900, 1000)
            .unwrap();
        let two = store
            .mint("run", "b", &[], serde_json::json!({"n": 2}), 900, 1000)
            .unwrap();
        assert_ne!(one.token, two.token);
        assert_eq!(store.pending(1001).unwrap().len(), 2);
    }

    #[test]
    fn autoconfirm_is_decided_by_host_count_alone() {
        // "This command is read-only" is not machine-classifiable, so content
        // never widens the exemption. `curl … | sh` reads like a fetch.
        assert!(may_autoconfirm(1, 2));
        assert!(may_autoconfirm(2, 2));
        assert!(!may_autoconfirm(3, 2));
        assert!(!may_autoconfirm(1, 0));
    }

    #[test]
    fn only_one_of_many_concurrent_confirmations_wins() {
        // Not a theoretical race. MCP handles requests concurrently, and an
        // agent that fires the same confirmation twice is the ordinary shape of
        // a retry — observed against the real server, where the second call
        // reached `consume` before the first had returned.
        let store = store("concurrent");
        let plan = mint(&store, "run", 1000);
        let winners = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

        std::thread::scope(|scope| {
            for _ in 0..8 {
                let store = store.clone();
                let token = plan.token.clone();
                let winners = std::sync::Arc::clone(&winners);
                scope.spawn(move || {
                    if store.consume(&token, "run", 1001).is_ok() {
                        winners.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                });
            }
        });

        assert_eq!(
            winners.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a one-shot token was spent more than once"
        );
    }

    #[test]
    fn a_store_that_was_never_written_lists_nothing_rather_than_failing() {
        let store = PlanStore::at(
            std::env::temp_dir().join(format!("spacedeck-plans-absent-{}", std::process::id())),
        );
        assert!(store.pending(1).unwrap().is_empty());
    }

    fn gate_for<'a>(
        hosts: &'a [String],
        token: Option<&'a str>,
        payload: serde_json::Value,
    ) -> Gate<'a> {
        Gate {
            face: crate::audit::Face::Cli,
            action: "run",
            token,
            summary: "run uname on three hosts",
            on: "@work",
            argv: vec!["uname".to_owned(), "-m".to_owned()],
            hosts,
            payload,
        }
    }

    /// The rail, end to end: a wide call is held, the token it mints spends
    /// once, and the second attempt is refused.
    #[test]
    fn a_wide_call_is_held_and_its_token_spends_exactly_once() {
        let store = store("gate-once");
        let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let payload = serde_json::json!({"hosts": "@work", "command": ["uname"]});
        let now = 1_000;

        let held = check(&store, &gate_for(&hosts, None, payload.clone()), 2, now).unwrap();
        let Gated::Confirm { entry, plan } = held else {
            panic!("a three-host call under a cap of two must be held");
        };
        assert!(entry.plan_only, "the trail says it was only a plan");
        assert_eq!(entry.on.as_deref(), Some("@work"));
        assert_eq!(entry.argv, ["uname", "-m"], "and what was looked at");

        let token = plan.token.clone();
        let proceed = check(
            &store,
            &gate_for(&hosts, Some(&token), payload.clone()),
            2,
            now,
        )
        .unwrap();
        assert!(matches!(proceed, Gated::Proceed { entry: Some(_) }));

        let again = check(&store, &gate_for(&hosts, Some(&token), payload), 2, now).unwrap_err();
        assert!(
            matches!(again, GateError::Token(_)),
            "a spent token is not a second authorisation: {again}"
        );
    }

    /// A token authorises *that plan*, not the verb in general — and is spent
    /// even when it is refused, so a caller cannot try variations until one is
    /// accepted.
    #[test]
    fn a_token_is_bound_to_the_hosts_and_the_payload_it_approved() {
        let store = store("gate-bound");
        let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let approved = serde_json::json!({"command": ["echo", "hi"]});
        let now = 1_000;

        let Gated::Confirm { plan, .. } =
            check(&store, &gate_for(&hosts, None, approved.clone()), 2, now).unwrap()
        else {
            panic!("held");
        };
        let token = plan.token.clone();

        let other = serde_json::json!({"command": ["rm", "-rf", "/data"]});
        let refused = check(&store, &gate_for(&hosts, Some(&token), other), 2, now).unwrap_err();
        assert!(matches!(refused, GateError::WrongCall { .. }), "{refused}");

        // Spent, even though it was refused.
        let after = check(&store, &gate_for(&hosts, Some(&token), approved), 2, now).unwrap_err();
        assert!(matches!(after, GateError::Token(_)), "{after}");
    }

    /// Inside the limit, no round trip and no record: the face writes its own
    /// completed entry when the call is done.
    #[test]
    fn a_narrow_call_autoconfirms() {
        let store = store("gate-narrow");
        let hosts = vec!["a".to_owned(), "b".to_owned()];
        let decided = check(
            &store,
            &gate_for(&hosts, None, serde_json::json!({})),
            2,
            1_000,
        )
        .unwrap();
        assert!(matches!(decided, Gated::Proceed { entry: None }));
    }

    #[test]
    fn a_thousand_plans_minted_in_one_second_are_a_thousand_tokens() {
        // The token used to be a hash of the action, the second and the
        // payload, so this loop produced one token a thousand times and the
        // store held one file.
        let store = store("same-second");
        let mut seen = std::collections::HashSet::new();
        for _ in 0..1000 {
            let plan = mint(&store, "run", 1_000);
            assert!(
                seen.insert(plan.token.clone()),
                "{} minted twice",
                plan.token
            );
        }
        assert_eq!(seen.len(), 1000);
    }

    #[test]
    fn two_plans_minted_in_one_second_for_different_hosts_both_survive() {
        // The defect this pins is not that a token was guessable. It is that
        // the host set is a field of the record and was not part of what the
        // token was derived from, so the second mint overwrote the first file
        // and the surviving token authorised the other plan's machines.
        let store = store("different-hosts");
        let payload = serde_json::json!({"profile": "pull-logs"});
        let first = store
            .mint(
                "sync",
                "pull-logs from nova",
                &["nova".to_owned()],
                payload.clone(),
                DEFAULT_TTL_SECS,
                1_000,
            )
            .unwrap();
        let second = store
            .mint(
                "sync",
                "pull-logs from @all",
                &["nova".to_owned(), "relay01".to_owned()],
                payload,
                DEFAULT_TTL_SECS,
                1_000,
            )
            .unwrap();

        assert_ne!(first.token, second.token);
        assert_eq!(
            store.peek(&first.token, 1_001).unwrap().hosts,
            vec!["nova".to_owned()]
        );
        assert_eq!(
            store.peek(&second.token, 1_001).unwrap().hosts,
            vec!["nova".to_owned(), "relay01".to_owned()]
        );
    }
}
