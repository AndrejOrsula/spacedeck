//! Client and host context cache declarations.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Mutex;

use super::HostContext;
use crate::capability::Capabilities;
use crate::inventory::Host;
use crate::token::TokenAuthority;
use crate::transport::Transport;

/// A client-side handle to the fleet's job engine.
pub struct JobClient<'a> {
    pub(super) transport: &'a dyn Transport,
    pub(super) contexts: ContextCache,
    pub(super) authority: Option<TokenAuthority>,
}

/// One host's cached context and cold-probe turnstile.
///
/// The host copy is the cache identity. Inventory aliases are reusable, so a
/// changed destination or other host setting must not receive a context probed
/// for the old configuration. The value lock is held only for this host while
/// a cold probe runs; it is never held while acquiring the cache map lock.
#[derive(Debug)]
pub struct ContextEntry {
    pub(super) host: Host,
    pub(super) value: Mutex<ContextValue>,
}

impl ContextEntry {
    pub(super) fn new(host: Host) -> Self {
        Self {
            host,
            value: Mutex::new(ContextValue::default()),
        }
    }
}

/// A host's raw probe and the stateful context derived from it.
///
/// The raw capability answer is useful to read-only fleet views even when a
/// host has no stable machine identity. The state root is deliberately kept
/// separate: only a capability answer with an identity may become a job
/// context. Both values share this one lock so a cold probe is single-flight
/// across `capabilities` and `context` callers.
#[derive(Debug, Default)]
pub(super) struct ContextValue {
    pub(super) capabilities: Option<Arc<Capabilities>>,
    pub(super) context: Option<Arc<HostContext>>,
}

/// A per-host capability/context cache that outlives any one [`JobClient`].
///
/// A `JobClient` borrows its transport, so a long-lived process cannot simply
/// keep one: `serve` builds a client per request, and for a long time that
/// meant re-probing every host on every call — the capability cache and the
/// telemetry TTL never helped the one face built to have many viewers. The
/// cache is therefore its own value, shared by clone, and a client made with
/// [`JobClient::with_contexts`] inherits what earlier ones learned. Each map
/// value also serialises only the cold probe for its own host, so a slow host
/// cannot hold up probes for another one.
pub type ContextCache = Arc<Mutex<HashMap<String, Arc<ContextEntry>>>>;
