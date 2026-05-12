//! Per-node registry of in-flight interactive transactions.
//!
//! [`TxManager`] already owns the machinery for beginning, committing,
//! and aborting transactions - but a `Transaction` value is `!Clone`
//! and [`TxManager::commit`] consumes it. That shape is fine for tests
//! that stack the whole flow in one function, but it doesn't fit the
//! public `Rhizome.BeginTx -> ... -> CommitTx` gRPC surface, where the
//! transaction lives between RPCs and has to be looked up by id.
//!
//! [`TxRegistry`] sits on top of the manager and closes that gap:
//!
//! * `begin(level)` delegates to [`TxManager::begin_with_isolation`]
//!   and stashes the resulting [`Transaction`] under its [`TxId`].
//! * `commit(tx_id)` / `abort(tx_id)` remove the entry and hand the
//!   owned `Transaction` back to the manager.
//! * `with_tx<F>(tx_id, f)` loans an `&mut Transaction` to `f` so
//!   tx-aware reads and writes can mutate buffered state
//!   without removing the session.
//!
//! Each entry is `Arc<Mutex<Option<Transaction>>>`: the `Arc<Mutex<_>>`
//! lets concurrent RPCs serialise access to the same handle, and the
//! inner `Option` lets `commit`/`abort` take the value out by value
//! (so the manager can consume it) while keeping the slot addressable
//! for cleanup. The outer map is itself behind a `Mutex` - writes to
//! the map (begin, commit, abort) are low-frequency relative to
//! per-tx work and don't justify a sharded hashmap yet.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use clockwork_ferryman::RaftNodeHandle;
use prost::Message as _;
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Op, WriteCommand};
use transaxxxtion::{IsolationLevel, Transaction, TxError, TxId, TxManager};

/// Handle returned from `begin`: just enough to address the stashed
/// session on commit/abort. The `start_ts` is echoed back so clients
/// that pin cursors at the same snapshot don't need a
/// separate round-trip.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxSessionHandle {
    pub tx_id: TxId,
    pub start_ts: Hlc,
}

/// Errors that can arise while routing an interactive tx through the
/// registry. Callers translate these into gRPC `Status` codes at the
/// service boundary.
#[derive(Debug, thiserror::Error)]
pub enum TxRegistryError {
    /// No entry for the supplied `tx_id`. Either the session was never
    /// opened, or it was already committed/aborted and cleaned up.
    #[error("unknown tx id {0}")]
    Unknown(u64),

    /// The session exists but another concurrent commit/abort already
    /// drained the `Transaction` out of the slot. Shouldn't happen in
    /// correct clients but we surface it rather than panic.
    #[error("tx {0} is already being finalised")]
    AlreadyFinalising(u64),

    /// The manager rejected the commit (SSI serialization failure,
    /// deadlock victim, storage error). The embedded [`TxError`] is
    /// exact; the gRPC mapper turns it into `Aborted` or `Internal`.
    #[error("tx {id}: {source}")]
    Manager {
        id: u64,
        #[source]
        source: TxError,
    },

    /// raft propose rejected the `WriteCommand`. The
    /// transaction has already been rolled back via
    /// `TxManager::cancel_commit`, so callers map this into
    /// `Code::Aborted` (retryable) or `Code::Internal`.
    #[error("tx {id}: raft propose failed: {message}")]
    Propose { id: u64, message: String },
}

type Slot = Arc<Mutex<Option<Transaction>>>;

/// Registry of live interactive transactions keyed by [`TxId`].
///
/// Cheaply shareable - `Arc<TxRegistry>` for every service that needs
/// to reach into an in-flight session.
///
/// when constructed via [`with_raft`](Self::with_raft) the
/// registry routes commits through `raft.propose(WriteCommand)` so
/// followers see the writes via the state-machine apply path - same
/// dispatch as autocommit `Rhizome.CreateVertex`. When constructed
/// via [`new`](Self::new) (legacy/test path), commits go through
/// `TxManager::commit` which calls `engine.apply` directly - bypasses
/// raft, suitable only for single-engine unit tests.
pub struct TxRegistry {
    manager: Arc<TxManager>,
    /// `Some` for production wiring: proposes buffered writes as a
    /// `WriteCommand` through raft so that apply goes through the same
    /// state-machine path as autocommit. `None` keeps the legacy direct-
    /// apply path used by single-engine unit tests.
    raft: Option<Arc<RaftNodeHandle>>,
    sessions: Mutex<HashMap<TxId, Slot>>,
}

impl TxRegistry {
    /// Wrap an existing [`TxManager`] in a registry without raft -
    /// commits flush via `engine.apply` directly. Suitable for unit
    /// tests. Production code should use [`with_raft`](Self::with_raft).
    #[must_use]
    pub fn new(manager: Arc<TxManager>) -> Self {
        Self {
            manager,
            raft: None,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    /// production constructor - commits go through raft so
    /// followers see writes via state-machine apply.
    #[must_use]
    pub fn with_raft(manager: Arc<TxManager>, raft: Arc<RaftNodeHandle>) -> Self {
        Self {
            manager,
            raft: Some(raft),
            sessions: Mutex::new(HashMap::new()),
        }
    }

    /// Shared manager handle - exposed so service state that already
    /// needs the registry can avoid carrying a second `Arc<TxManager>`.
    #[must_use]
    pub fn manager(&self) -> &Arc<TxManager> {
        &self.manager
    }

    /// Number of currently-open sessions. Observability only.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.sessions
            .lock()
            .expect("tx registry mutex poisoned")
            .len()
    }

    /// Open a fresh session at `level` and stash the resulting
    /// `Transaction`. The returned [`TxSessionHandle`] is what the
    /// public service puts on the wire.
    pub fn begin(&self, level: IsolationLevel) -> TxSessionHandle {
        let tx = self.manager.begin_with_isolation(level);
        let id = tx.id();
        let start_ts = tx.start_ts();
        let slot: Slot = Arc::new(Mutex::new(Some(tx)));
        self.sessions
            .lock()
            .expect("tx registry mutex poisoned")
            .insert(id, slot);
        TxSessionHandle {
            tx_id: id,
            start_ts,
        }
    }

    /// Finalise a session with a successful commit. Consumes the slot
    /// so a subsequent commit/abort on the same id returns
    /// [`TxRegistryError::Unknown`].
    ///
    /// when the registry was built via
    /// [`with_raft`](Self::with_raft), buffered writes go through
    /// `raft.propose(WriteCommand)` so followers see them via the
    /// state-machine apply path (same dispatch as autocommit
    /// `Rhizome.CreateVertex`). The registry is responsible for the
    /// full prepare->propose->finalize sequence so the
    /// `TxManager`'s active-set, SSI conflict graph and wait-graph
    /// stay consistent on every code path.
    ///
    /// Failure modes:
    /// - SSI pivot abort, deadlock-poison, invalid-state - surface
    ///   as `Manager { source: TxError::* }`.
    /// - raft propose rejection (timeout, leader lost, ...) - surface
    ///   as `Propose { message: ... }`. The transaction has already
    ///   been rolled back through `cancel_commit` before this returns.
    /// - Read-only tx (empty write set) - bypasses raft entirely,
    ///   `prepare_commit` + `finalize_commit` give back the
    ///   `commit_ts` without a propose.
    pub async fn commit(&self, tx_id: TxId) -> Result<Hlc, TxRegistryError> {
        let mut tx = self.take_tx(tx_id)?;
        let commit_ts =
            self.manager
                .prepare_commit(&mut tx)
                .map_err(|source| TxRegistryError::Manager {
                    id: tx_id.0,
                    source,
                })?;

        let Some(raft) = self.raft.clone() else {
            // Legacy path - commit straight through engine.apply.
            // Used by single-engine unit tests; production uses
            // `with_raft`.
            return self
                .manager
                .commit_after_prepare(tx, commit_ts)
                .map_err(|source| TxRegistryError::Manager {
                    id: tx_id.0,
                    source,
                });
        };

        let ops: Vec<Op> = tx.drain_writes_into_ops();
        if !ops.is_empty() {
            // same `WriteCommand` shape as
            // `propose_ops_with_idempotency` for autocommit RPCs -
            // `commit_at_ms` carries `commit_ts.physical` so the
            // SM apply-path stamps versioned MVCC rows at the same
            // HLC the manager just minted.
            let cmd = WriteCommand {
                ops,
                commit_at_ms: commit_ts.physical,
                idempotency_key: Vec::new(),
                idempotency_now_ms: 0,
                idempotency_expires_ms: 0,
            };
            let payload = cmd.encode_to_vec();
            if let Err(e) = raft.propose(payload).await {
                self.manager.cancel_commit(tx);
                return Err(TxRegistryError::Propose {
                    id: tx_id.0,
                    message: e.to_string(),
                });
            }
        }
        self.manager
            .finalize_commit(tx, commit_ts)
            .map_err(|source| TxRegistryError::Manager {
                id: tx_id.0,
                source,
            })
    }

    /// Finalise a session with an abort. Never fails on its own; a
    /// missing entry yields [`TxRegistryError::Unknown`] so the caller
    /// can distinguish "double-abort" from a real cleanup.
    pub fn abort(&self, tx_id: TxId) -> Result<(), TxRegistryError> {
        let tx = self.take_tx(tx_id)?;
        self.manager.abort(tx);
        Ok(())
    }

    /// Loan the session's `Transaction` to `f` under its per-session
    /// mutex. (reads) and (writes) route tx-aware RPCs
    /// through this path so concurrent calls on the same handle are
    /// serialised per-session without holding the map-level lock.
    ///
    /// Propagates `TxRegistryError::Unknown` for missing sessions and
    /// `AlreadyFinalising` for slots whose `Transaction` has been
    /// taken by a concurrent commit/abort.
    pub fn with_tx<F, R>(&self, tx_id: TxId, f: F) -> Result<R, TxRegistryError>
    where
        F: FnOnce(&mut Transaction) -> R,
    {
        let slot = {
            let sessions = self.sessions.lock().expect("tx registry mutex poisoned");
            sessions
                .get(&tx_id)
                .cloned()
                .ok_or(TxRegistryError::Unknown(tx_id.0))?
        };
        let mut guard = slot.lock().expect("tx session mutex poisoned");
        let tx = guard
            .as_mut()
            .ok_or(TxRegistryError::AlreadyFinalising(tx_id.0))?;
        Ok(f(tx))
    }

    /// Pop the slot, take its `Transaction`, and hand it back. Helper
    /// shared by `commit` and `abort`; keeping it in one place means
    /// the map is touched exactly once per finalise.
    fn take_tx(&self, tx_id: TxId) -> Result<Transaction, TxRegistryError> {
        let slot = self
            .sessions
            .lock()
            .expect("tx registry mutex poisoned")
            .remove(&tx_id)
            .ok_or(TxRegistryError::Unknown(tx_id.0))?;
        let mut guard = slot.lock().expect("tx session mutex poisoned");
        guard
            .take()
            .ok_or(TxRegistryError::AlreadyFinalising(tx_id.0))
    }
}

impl std::fmt::Debug for TxRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxRegistry")
            .field("active", &self.active_count())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::BedrockEngine;

    fn open_manager() -> (tempfile::TempDir, Arc<TxManager>) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        (dir, Arc::new(TxManager::new(engine)))
    }

    #[tokio::test]
    async fn begin_then_commit_drops_the_session() {
        let (_d, mgr) = open_manager();
        let reg = TxRegistry::new(mgr);
        let h = reg.begin(IsolationLevel::Snapshot);
        assert_eq!(reg.active_count(), 1);
        reg.commit(h.tx_id).await.expect("empty tx commits cleanly");
        assert_eq!(reg.active_count(), 0);
        // Double-commit / unknown id surface as Unknown, not panic.
        let err = reg.commit(h.tx_id).await.unwrap_err();
        assert!(matches!(err, TxRegistryError::Unknown(id) if id == h.tx_id.0));
    }

    #[test]
    fn begin_then_abort_drops_the_session() {
        let (_d, mgr) = open_manager();
        let reg = TxRegistry::new(mgr);
        let h = reg.begin(IsolationLevel::Snapshot);
        reg.abort(h.tx_id).expect("abort succeeds");
        assert_eq!(reg.active_count(), 0);
    }

    #[tokio::test]
    async fn unknown_id_is_surfaced_not_panicked() {
        let (_d, mgr) = open_manager();
        let reg = TxRegistry::new(mgr);
        let err = reg.commit(TxId(999)).await.unwrap_err();
        assert!(matches!(err, TxRegistryError::Unknown(999)));
        let err = reg.abort(TxId(999)).unwrap_err();
        assert!(matches!(err, TxRegistryError::Unknown(999)));
    }

    #[tokio::test]
    async fn with_tx_loans_mutable_access() {
        use rhizome_proto::v1::Vertex;
        let (_d, mgr) = open_manager();
        let reg = TxRegistry::new(mgr);
        let h = reg.begin(IsolationLevel::Snapshot);
        let ok = reg
            .with_tx(h.tx_id, |tx| {
                tx.put_vertex(Vertex {
                    id: 1,
                    vertex_type: "x".into(),
                    properties: vec![],
                    embedding: None,
                    updated_at: None,
                })
                .map(|()| 1)
            })
            .expect("session exists");
        assert_eq!(ok.unwrap(), 1);
        // Session is still open - `with_tx` does not remove it.
        assert_eq!(reg.active_count(), 1);
        reg.commit(h.tx_id).await.expect("buffered vertex commits");
    }

    #[test]
    fn isolation_level_flows_through_begin() {
        let (_d, mgr) = open_manager();
        let reg = TxRegistry::new(Arc::clone(&mgr));
        // Serializable must register a slot in the manager's conflict graph.
        let h = reg.begin(IsolationLevel::Serializable);
        assert_eq!(mgr.conflict_graph().slot_count(), 1);
        reg.abort(h.tx_id).unwrap();
    }

    #[test]
    fn handle_echoes_manager_tx_id_and_start_ts() {
        let (_d, mgr) = open_manager();
        let reg = TxRegistry::new(Arc::clone(&mgr));
        let h = reg.begin(IsolationLevel::Snapshot);
        // Monotonic ids starting at 0; start_ts strictly before the next begin.
        let h2 = reg.begin(IsolationLevel::Snapshot);
        assert!(h.tx_id.0 < h2.tx_id.0);
        assert!(h.start_ts < h2.start_ts);
        reg.abort(h.tx_id).unwrap();
        reg.abort(h2.tx_id).unwrap();
    }
}
