//! A bound on how many MCP-over-HTTP sessions are open at once.
//!
//! rmcp's [`LocalSessionManager`] (3.2 through 3.9) keeps every legacy session
//! in a map until the client deletes it or it sits idle for five minutes, and it has no
//! count limit, so a holder of the token could open sessions faster than they
//! expire. [`BoundedSessions`] wraps it, refuses a session past
//! [`MAX_MCP_SESSIONS`], and marks the refusal for the request being served so
//! the guard in front of the mount can answer 503 rather than the SDK's 500.
//! Stateless `2026-07-28` requests never reach `create_session`.

use futures::Stream;
use rmcp::model::{ClientJsonRpcMessage, ServerJsonRpcMessage};
use rmcp::transport::streamable_http_server::session::local::{
    LocalSessionManager, LocalSessionManagerError,
};
use rmcp::transport::streamable_http_server::session::{
    EventStore, RestoreOutcome, ServerSseMessage, SessionId, SessionManager,
};
use std::cell::Cell;
use std::sync::Arc;
use tokio::sync::Mutex;

/// How many legacy sessions the `/mcp` mount holds at once.
///
/// One agent holds one session; a few agents reconnecting after a network
/// change hold a few more until the old ones expire. Sixty-four is far above
/// what one operator's agents open and still bounds the workers, channels and
/// event buffers each session keeps.
pub(crate) const MAX_MCP_SESSIONS: usize = 64;

tokio::task_local! {
    /// Set when `create_session` refused the request being served.
    ///
    /// A task-local rather than a field: the SDK maps every session-manager
    /// error to 500, and the request's own task is where both the refusal and
    /// the guard that rewrites it run.
    static REFUSED: Cell<bool>;
}

/// What a guarded `/mcp` request produced and whether session admission refused it.
pub(crate) struct AdmissionOutcome<T> {
    /// The inner handler's response.
    pub(crate) result: T,
    /// `true` when `create_session` refused a session because the table is full.
    pub(crate) over_limit: bool,
}

/// Runs `serve` and reports whether it was refused a session for being full.
pub(crate) async fn watching_admission<T>(serve: impl Future<Output = T>) -> AdmissionOutcome<T> {
    REFUSED
        .scope(Cell::new(false), async {
            let result = serve.await;
            AdmissionOutcome {
                result,
                over_limit: REFUSED.with(Cell::get),
            }
        })
        .await
}

/// Why the `/mcp` mount's session table refused or failed an operation.
///
/// Not sent as written: `Full` reaches the client as the 503 `refused` body
/// `guard_mcp` writes, and `Local` as rmcp's own answer for the request.
#[derive(Debug, thiserror::Error)]
pub(crate) enum BoundedSessionError {
    /// An `initialize` would open one session more than the mount holds.
    #[error("{0} MCP sessions are open, the most this server holds")]
    Full(usize),
    /// rmcp's session manager failed: an unknown session id, or a session
    /// whose worker has stopped.
    #[error(transparent)]
    Local(#[from] LocalSessionManagerError),
}

/// [`LocalSessionManager`] with a ceiling on live sessions.
#[derive(Debug)]
pub(crate) struct BoundedSessions {
    inner: LocalSessionManager,
    limit: usize,
    /// Serializes admission, so two `initialize` requests at the ceiling cannot
    /// both see room: the inner manager inserts before `create_session`
    /// returns, and closing only ever frees places.
    admission: Mutex<()>,
}

impl BoundedSessions {
    /// A manager that holds at most `limit` sessions.
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            inner: LocalSessionManager::default(),
            limit,
            admission: Mutex::new(()),
        }
    }
}

impl SessionManager for BoundedSessions {
    type Error = BoundedSessionError;
    type Transport = <LocalSessionManager as SessionManager>::Transport;

    async fn create_session(&self) -> Result<(SessionId, Self::Transport), Self::Error> {
        let _admission = self.admission.lock().await;
        if self.inner.sessions.read().await.len() >= self.limit {
            // Outside a guarded request there is nobody to tell; the error
            // still refuses the session.
            let _ = REFUSED.try_with(|refused| refused.set(true));
            return Err(BoundedSessionError::Full(self.limit));
        }
        Ok(self.inner.create_session().await?)
    }

    async fn initialize_session(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<ServerJsonRpcMessage, Self::Error> {
        Ok(self.inner.initialize_session(id, message).await?)
    }

    async fn has_session(&self, id: &SessionId) -> Result<bool, Self::Error> {
        Ok(self.inner.has_session(id).await?)
    }

    async fn close_session(&self, id: &SessionId) -> Result<(), Self::Error> {
        Ok(self.inner.close_session(id).await?)
    }

    async fn create_stream(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        Ok(self.inner.create_stream(id, message).await?)
    }

    async fn accept_message(
        &self,
        id: &SessionId,
        message: ClientJsonRpcMessage,
    ) -> Result<(), Self::Error> {
        Ok(self.inner.accept_message(id, message).await?)
    }

    async fn create_standalone_stream(
        &self,
        id: &SessionId,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        Ok(self.inner.create_standalone_stream(id).await?)
    }

    async fn resume(
        &self,
        id: &SessionId,
        last_event_id: String,
    ) -> Result<impl Stream<Item = ServerSseMessage> + Send + Sync + 'static, Self::Error> {
        Ok(self.inner.resume(id, last_event_id).await?)
    }

    async fn restore_session(
        &self,
        id: SessionId,
    ) -> Result<RestoreOutcome<Self::Transport>, Self::Error> {
        Ok(self.inner.restore_session(id).await?)
    }

    fn event_store(&self) -> Option<Arc<dyn EventStore>> {
        self.inner.event_store()
    }
}
