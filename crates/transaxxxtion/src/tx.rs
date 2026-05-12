//! Transaction object with Snapshot Isolation semantics.
//!
//! A `Transaction` is a single-shard unit of work over an MVCC store.
//! Reads are served from a *write buffer* first (read-your-writes),
//! then fall back to a snapshot lookup at `start_ts`. Writes stay
//! buffered until `commit`, which flushes them atomically to the
//! versioned CFs at a single `commit_ts` via one `rocksdb::WriteBatch`.
//!
//! The buffer carries two parallel sets - vertex mutations keyed by
//! `id` and edge mutations keyed by `(from, edge_type, to)` - so a
//! single tx can touch both kinds atomically. The 2PC coordinator
//! walks them uniformly through [`write_intents`](Transaction::write_intents),
//! which yields an [`IntentKey`] that the coordinator then maps to the
//! right `CF_LOCK` / MVCC / `CF_WRITE` operations.
//!
//! ## Isolation
//!
//! Every read from storage is pinned to `start_ts`: a concurrent
//! transaction that commits `commit_ts > start_ts` is invisible to us
//! - that's SI. We do not detect write-write conflicts here; the
//! `TxManager` is responsible for ordering commits and,
//! when we later add it, for rejecting lost updates. This layer
//! enforces only the local invariants: terminal states are sticky,
//! and `commit_ts` must not precede `start_ts`.
//!
//! ## Read set
//!
//! We record every vertex id and edge triple that the transaction has
//! read from storage. SI doesn't strictly need it - it's there so a
//! future SSI upgrade (or an external validator) can detect rw-anti-
//! dependencies without a core rewrite.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bedrock::lock::{edge_lock_key, vertex_lock_key};
use bedrock::mvcc;
use bedrock::resolver::{LockResolver, PrimaryProbe, ResolveReport};
use bedrock::BedrockEngine;
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{
    op::Kind, Edge, EdgeDelete, Op, RestoreEdgeOp, RestoreVertexOp, SoftDeleteEdge,
    SoftDeleteVertex, Vertex, VertexDelete,
};

use crate::deadlock::{CrossShardWaitSink, LocalWaitGraph, LockProbeOutcome, LockProbeOutcomeSink};
use crate::error::{Result, TxError};
use crate::ssi::{ConflictGraph, IsolationLevel};

/// Stable identifier for a transaction. Scoped to a single shard +
/// process; the `TxManager` assigns them monotonically.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TxId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxState {
    Active,
    Committed,
    Aborted,
}

/// Key identifying the entity a buffered write targets. Used by the
/// 2PC coordinator to pick a uniform `CF_LOCK` key for every kind of
/// write, and to dispatch payload encoding on prewrite.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum IntentKey {
    Vertex(u64),
    Edge {
        from: u64,
        edge_type: String,
        to: u64,
    },
}

impl IntentKey {
    /// Canonical `CF_LOCK` key for this intent. Errors if the edge
    /// type encoding exceeds the bedrock key-length limit.
    pub fn lock_key(&self) -> bedrock::Result<Vec<u8>> {
        match self {
            IntentKey::Vertex(id) => Ok(vertex_lock_key(*id).to_vec()),
            IntentKey::Edge {
                from,
                edge_type,
                to,
            } => edge_lock_key(*from, edge_type, *to),
        }
    }
}

/// Buffered vertex mutation. Covers the full autocommit surface
/// (`Rhizome.{CreateVertex, DeleteVertex, RestoreVertex}`) inside a
/// transaction, so the gRPC handler never needs an `Unimplemented`
/// fallback for tx-bound writes.
#[derive(Clone, Debug)]
enum VertexWriteOp {
    Put(Vertex),
    /// Hard delete with `cascade` flag - matches `VertexDelete` proto.
    Delete {
        cascade: bool,
    },
    /// Soft delete: tombstone with TTL. Timestamps are
    /// stamped by the proposer (handler) before the buffered op
    /// reaches `drain_writes_into_ops`, so apply is deterministic
    /// across replicas.
    SoftDelete {
        cascade: bool,
        deleted_at_ms: u64,
        expires_at_ms: u64,
    },
    /// Restore from a live tombstone within `expires_at_ms`.
    /// Apply-time check on the SM decides if it's a no-op.
    Restore {
        restore_at_ms: u64,
        expiry_check_ms: u64,
    },
}

/// kind-tag of a buffered vertex op for conflict
/// detection across pairs of writes against the same id within the
/// same transaction. We compare *kinds* and not the full op shapes
/// because the conflict-or-not decision is independent of the
/// payload (the `Vertex` inside `Put`, the `cascade` flag inside
/// `Delete`, the timestamps inside `SoftDelete`/`Restore`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VertexOpKind {
    Put,
    Delete,
    SoftDelete,
    Restore,
}

impl VertexWriteOp {
    fn kind(&self) -> VertexOpKind {
        match self {
            Self::Put(_) => VertexOpKind::Put,
            Self::Delete { .. } => VertexOpKind::Delete,
            Self::SoftDelete { .. } => VertexOpKind::SoftDelete,
            Self::Restore { .. } => VertexOpKind::Restore,
        }
    }
}

/// greatest `Hlc` strictly less than `ts`. Used to
/// reach the pre-tombstone version: `mvcc::get_vertex_at(_, ts)`
/// is `<= ts`, so feeding `deleted_at` itself returns the
/// tombstone row. Decrementing `ts` by one HLC tick lands on the
/// last live version. The choice of `(physical-1, u32::MAX)` for
/// the wrap is the minimum decrement that preserves total order.
fn predecessor_hlc(ts: Hlc) -> Hlc {
    if ts.logical > 0 {
        Hlc::new(ts.physical, ts.logical - 1)
    } else if ts.physical > 0 {
        Hlc::new(ts.physical - 1, u32::MAX)
    } else {
        Hlc::ZERO
    }
}

/// gate the buffered-write insert. Returns
/// `ConstraintViolation` when the new op is semantically
/// incompatible with the previous one for the same id; the caller
/// then refuses the request without overwriting the buffer.
///
/// The forbidden pairs are `Put -> Restore` and `Restore -> Put`:
///
/// * `Put -> Restore` - the buffered `Put` hasn't reached storage,
///   so there's no tombstone to restore from. Either the caller
///   meant to overwrite the buffered Put (in which case they
///   should issue a new `Put`), or they conflated the two -
///   either way the request is incoherent.
/// * `Restore -> Put` - the `Restore` is supposed to revive the
///   pre-tombstone payload at apply-time. A buffered `Put` over
///   it would silently discard whatever the apply path computes.
///   If the caller wants a specific new payload, they should
///   `Put` directly without the `Restore`.
///
/// Every other pair (Put->Put, Put->Delete, Delete->Put, ...) is a
/// valid overwrite or idempotent no-op and gets through.
fn check_vertex_op_compat(prev: Option<&VertexWriteOp>, new: VertexOpKind, id: u64) -> Result<()> {
    use VertexOpKind::{Put, Restore};
    let prev_kind = match prev {
        Some(op) => op.kind(),
        None => return Ok(()),
    };
    match (prev_kind, new) {
        (Put, Restore) | (Restore, Put) => Err(TxError::ConstraintViolation(format!(
            "vertex {id}: buffered {prev_kind:?} cannot be followed by {new:?} \
             in the same transaction (semantically incoherent)"
        ))),
        _ => Ok(()),
    }
}

/// same `Put<->Restore` forbidden-pair gate as
/// [`check_vertex_op_compat`] - the same incoherence reasoning
/// applies (Restore over a buffered Put has nothing to revive;
/// Put over a buffered Restore silently discards the apply-time
/// payload). Wired into all four edge write methods.
fn check_edge_op_compat(
    prev: Option<&EdgeWriteOp>,
    new: EdgeOpKind,
    from: u64,
    edge_type: &str,
    to: u64,
) -> Result<()> {
    use EdgeOpKind::{Put, Restore};
    let prev_kind = match prev {
        Some(op) => op.kind(),
        None => return Ok(()),
    };
    match (prev_kind, new) {
        (Put, Restore) | (Restore, Put) => Err(TxError::ConstraintViolation(format!(
            "edge ({from}, {edge_type}, {to}): buffered {prev_kind:?} cannot be \
             followed by {new:?} in the same transaction (semantically incoherent)"
        ))),
        _ => Ok(()),
    }
}

/// Buffered edge mutation. Same four-shape pattern as
/// [`VertexWriteOp`]; tx-aware edge handlers land in.
#[derive(Clone, Debug)]
enum EdgeWriteOp {
    Put(Edge),
    Delete,
    SoftDelete {
        deleted_at_ms: u64,
        expires_at_ms: u64,
    },
    Restore {
        restore_at_ms: u64,
        expiry_check_ms: u64,
    },
}

/// kind-tag of a buffered edge op for
/// conflict detection. Mirrors [`VertexOpKind`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EdgeOpKind {
    Put,
    Delete,
    SoftDelete,
    Restore,
}

impl EdgeWriteOp {
    fn kind(&self) -> EdgeOpKind {
        match self {
            Self::Put(_) => EdgeOpKind::Put,
            Self::Delete => EdgeOpKind::Delete,
            Self::SoftDelete { .. } => EdgeOpKind::SoftDelete,
            Self::Restore { .. } => EdgeOpKind::Restore,
        }
    }
}

/// Public classification of a buffered mutation. Exposed so the 2PC
/// coordinator can map each write to a `CF_WRITE` op tag (put vs
/// tombstone) without reaching into the transaction's private state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteKind {
    Put,
    Delete,
}

/// A single-shard ACID transaction under Snapshot Isolation.
///
/// `Transaction` does not hold any storage references: callers pass
/// the `BedrockEngine` into each method so the same tx object can be
/// driven from different contexts (foreground handler, background
/// worker, replay after raft apply).
pub struct Transaction {
    id: TxId,
    start_ts: Hlc,
    commit_ts: Option<Hlc>,
    read_set: HashSet<u64>,
    edge_read_set: HashSet<(u64, String, u64)>,
    vertex_writes: HashMap<u64, VertexWriteOp>,
    edge_writes: HashMap<(u64, String, u64), EdgeWriteOp>,
    state: TxState,
    isolation: IsolationLevel,
    /// Shared SSI conflict graph. Populated **only** when
    /// `isolation == Serializable`; for lower levels it's `None` and
    /// every read/write hook is a no-op.
    conflict: Option<Arc<ConflictGraph>>,
    /// Shared per-shard wait-for graph. When attached, every
    /// `Pending`-lock encounter records a wait edge so the global
    /// deadlock detector can see the shard's side of the picture.
    /// `None` for tests that don't exercise the distributed stack.
    wait: Option<Arc<LocalWaitGraph>>,
    /// Shard id this transaction was begun on. Used together with
    /// [`probe_sink`](Self::probe_sink) to classify `Pending`-lock waits
    /// as local (same shard) vs cross-shard - the latter fire a CMH
    /// probe via [`CrossShardWaitSink`] (ADR-006). Defaults to `0`
    /// for tests that don't model sharding.
    local_shard: u32,
    /// Optional sink that collects cross-shard wait tokens. Typically
    /// `rhizome_node::ProbeInitiator`. `None` means the shard opted
    /// out of CMH fast-path - the slow-path (Kotlin orchestrator) still
    /// catches any cycle on its next tick.
    probe_sink: Option<Arc<dyn CrossShardWaitSink>>,
    /// Optional sink that records every lock-probe outcome on the read
    /// path. Wired in `rhizome-node` to a Prometheus
    /// `Family<LockProbeOutcomeLabel, Counter>` exposed as
    /// `rhizome_lock_probe_outcomes_total{kind=...}`. `None` is the
    /// historical shape - kept for tests that don't model observability.
    lock_outcome_sink: Option<Arc<dyn LockProbeOutcomeSink>>,
}

impl Transaction {
    /// Start a new transaction with snapshot timestamp `start_ts`. The
    /// resulting tx runs under [`IsolationLevel::Snapshot`] with no
    /// SSI tracking - this is the historical shape used by every path
    /// that doesn't care about serializability.
    #[must_use]
    pub fn begin(id: TxId, start_ts: Hlc) -> Self {
        Self::begin_with_isolation(id, start_ts, IsolationLevel::Snapshot, None)
    }

    /// Start a transaction at an explicit `isolation` level, optionally
    /// attached to a shared SSI [`ConflictGraph`]. When `isolation` is
    /// [`IsolationLevel::Serializable`], the graph must be provided
    /// so reads and writes can record rw-dependencies; for lower
    /// levels `conflict` is ignored. The [`TxManager`] wraps this
    /// constructor and is the normal way transactions are produced.
    ///
    /// [`TxManager`]: crate::manager::TxManager
    #[must_use]
    pub fn begin_with_isolation(
        id: TxId,
        start_ts: Hlc,
        isolation: IsolationLevel,
        conflict: Option<Arc<ConflictGraph>>,
    ) -> Self {
        Self::begin_full(id, start_ts, isolation, conflict, None)
    }

    /// Combines the SSI and wait-graph attachments. Kept for callers
    /// that do not model sharding - delegates to
    /// [`begin_with_probe`](Self::begin_with_probe) with `local_shard = 0`
    /// and no [`CrossShardWaitSink`]. `TxManager::begin*` funnels through
    /// [`begin_with_probe`](Self::begin_with_probe) directly.
    #[must_use]
    pub fn begin_full(
        id: TxId,
        start_ts: Hlc,
        isolation: IsolationLevel,
        conflict: Option<Arc<ConflictGraph>>,
        wait: Option<Arc<LocalWaitGraph>>,
    ) -> Self {
        Self::begin_with_probe(id, start_ts, isolation, conflict, wait, 0, None)
    }

    /// Most-expressive constructor - extends [`begin_full`](Self::begin_full)
    /// with the shard identity and an optional cross-shard probe sink.
    /// `local_shard` is compared against the holder's shard inside
    /// [`LocalWaitGraph::record_wait_with_shard`] to decide whether a
    /// given wait is cross-shard; `probe_sink`, when attached, is
    /// notified about every cross-shard wait so the CMH fast-path can
    /// fire a probe (ADR-006).
    #[must_use]
    pub fn begin_with_probe(
        id: TxId,
        start_ts: Hlc,
        isolation: IsolationLevel,
        conflict: Option<Arc<ConflictGraph>>,
        wait: Option<Arc<LocalWaitGraph>>,
        local_shard: u32,
        probe_sink: Option<Arc<dyn CrossShardWaitSink>>,
    ) -> Self {
        Self {
            id,
            start_ts,
            commit_ts: None,
            read_set: HashSet::new(),
            edge_read_set: HashSet::new(),
            vertex_writes: HashMap::new(),
            edge_writes: HashMap::new(),
            state: TxState::Active,
            isolation,
            conflict,
            wait,
            local_shard,
            probe_sink,
            lock_outcome_sink: None,
        }
    }

    /// Builder: attach a [`LockProbeOutcomeSink`] so every lock-probe
    /// classification on the read path increments the corresponding
    /// counter. `None` (the default) means the transaction is silent -
    /// useful for unit tests that don't model observability.
    #[must_use]
    pub fn with_lock_outcome_sink(mut self, sink: Arc<dyn LockProbeOutcomeSink>) -> Self {
        self.lock_outcome_sink = Some(sink);
        self
    }

    /// Isolation level this tx is running under.
    #[must_use]
    pub fn isolation(&self) -> IsolationLevel {
        self.isolation
    }

    /// Handle to the shared conflict graph if SSI is enabled. Exposed
    /// so the [`TxManager`] can run commit-time validation.
    ///
    /// [`TxManager`]: crate::manager::TxManager
    #[must_use]
    pub fn conflict_graph(&self) -> Option<&Arc<ConflictGraph>> {
        self.conflict.as_ref()
    }

    /// Record a read in the SSI graph, using the canonical lock-key
    /// bytes. No-op for non-serializable tx or when the graph isn't
    /// attached - inline to keep the hot path branch-light.
    #[inline]
    fn ssi_record_read(&self, lock_key: &[u8]) {
        if self.isolation == IsolationLevel::Serializable {
            if let Some(g) = &self.conflict {
                g.record_read(self.id, lock_key);
            }
        }
    }

    /// Record a write in the SSI graph. Symmetric to
    /// [`ssi_record_read`](Self::ssi_record_read).
    #[inline]
    fn ssi_record_write(&self, lock_key: &[u8]) {
        if self.isolation == IsolationLevel::Serializable {
            if let Some(g) = &self.conflict {
                g.record_write(self.id, lock_key);
            }
        }
    }

    #[must_use]
    pub fn id(&self) -> TxId {
        self.id
    }

    #[must_use]
    pub fn start_ts(&self) -> Hlc {
        self.start_ts
    }

    #[must_use]
    pub fn commit_ts(&self) -> Option<Hlc> {
        self.commit_ts
    }

    #[must_use]
    pub fn state(&self) -> TxState {
        self.state
    }

    /// Vertex ids this transaction has read from storage (excludes
    /// read-your-writes hits, which never touch storage).
    #[must_use]
    pub fn read_set(&self) -> &HashSet<u64> {
        &self.read_set
    }

    /// Edge triples this transaction has read from storage.
    #[must_use]
    pub fn edge_read_set(&self) -> &HashSet<(u64, String, u64)> {
        &self.edge_read_set
    }

    /// Enumerate buffered writes as `(IntentKey, WriteKind)` pairs.
    /// The 2PC coordinator uses this during prepare to derive lock
    /// keys and during commit to pick the `CF_WRITE` op tag.
    pub fn write_intents(&self) -> impl Iterator<Item = (IntentKey, WriteKind)> + '_ {
        let v = self.vertex_writes.iter().map(|(&id, op)| {
            // SoftDelete-as-Delete (the lock should mirror
            // a tombstone-write); Restore-as-Put (the lock holds the
            // future live row even though we don't know its bytes
            // yet - apply-time SM resolves the payload).
            let kind = match op {
                VertexWriteOp::Put(_) | VertexWriteOp::Restore { .. } => WriteKind::Put,
                VertexWriteOp::Delete { .. } | VertexWriteOp::SoftDelete { .. } => {
                    WriteKind::Delete
                }
            };
            (IntentKey::Vertex(id), kind)
        });
        let e = self.edge_writes.iter().map(|((from, et, to), op)| {
            let kind = match op {
                EdgeWriteOp::Put(_) | EdgeWriteOp::Restore { .. } => WriteKind::Put,
                EdgeWriteOp::Delete | EdgeWriteOp::SoftDelete { .. } => WriteKind::Delete,
            };
            (
                IntentKey::Edge {
                    from: *from,
                    edge_type: et.clone(),
                    to: *to,
                },
                kind,
            )
        });
        v.chain(e)
    }

    /// Total number of buffered writes across vertices and edges.
    #[must_use]
    pub fn write_set_len(&self) -> usize {
        self.vertex_writes.len() + self.edge_writes.len()
    }

    /// Fetch the buffered `Vertex` value pending at `id`, if the
    /// pending op is a put. Returns `None` if the id is absent from
    /// the write set, is queued for deletion (hard or soft), or is
    /// queued for restore (Restore's payload is resolved at apply
    /// time and is not knowable here).
    #[must_use]
    pub fn buffered_vertex(&self, id: u64) -> Option<&Vertex> {
        match self.vertex_writes.get(&id) {
            Some(VertexWriteOp::Put(v)) => Some(v),
            _ => None,
        }
    }

    /// Fetch the buffered `Edge` value pending at `(from, edge_type, to)`,
    /// if the pending op is a put. Mirrors `buffered_vertex`.
    #[must_use]
    pub fn buffered_edge(&self, from: u64, edge_type: &str, to: u64) -> Option<&Edge> {
        let key = (from, edge_type.to_owned(), to);
        match self.edge_writes.get(&key) {
            Some(EdgeWriteOp::Put(e)) => Some(e),
            _ => None,
        }
    }

    /// Returns `true` while the transaction can still accept ops.
    #[must_use]
    pub fn is_active(&self) -> bool {
        matches!(self.state, TxState::Active)
    }

    /// Tx-aware vertex read with read-your-writes, restore-snapshot,
    /// and Percolator lock-probe - the only public read path.
    ///
    /// 1. **RYW (buffered `Put` / `Delete` / `SoftDelete`)** - surface
    ///    the in-tx mutation directly without touching the engine.
    /// 2. **RYW (buffered `Restore`)** - surface the pre-tombstone
    ///    payload via `mvcc::get_vertex_at(predecessor(deleted_at))`.
    ///    Same lookup the SM does at apply-time; eager evaluation
    ///    keeps RYW honest.
    /// 3. **Lock probe** - if `CF_LOCK` carries a record whose
    ///    `start_ts <= self.start_ts`, dispatch the resolver: roll
    ///    orphan forward / back, surface `Pending` as
    ///    [`TxError::WriteConflict`]. `now_ms` feeds the primary's
    ///    TTL check.
    /// 4. **MVCC snapshot** - read at `self.start_ts`, record into
    ///    `read_set` and SSI conflict graph.
    ///
    /// # Errors
    ///
    /// * [`TxError::WriteConflict`] - the target entity is locked by
    ///   an in-flight transaction and the probe could not decide its
    ///   fate (`Pending`). Callers should back off and retry.
    /// * Propagates storage errors as [`TxError::Bedrock`] /
    ///   [`TxError::Rocks`].
    pub fn get_vertex<P: PrimaryProbe>(
        &mut self,
        engine: &BedrockEngine,
        resolver: &LockResolver<'_, P>,
        id: u64,
        now_ms: u64,
    ) -> Result<Option<Vertex>> {
        self.ensure_active()?;
        match self.vertex_writes.get(&id) {
            Some(VertexWriteOp::Put(v)) => return Ok(Some(v.clone())),
            Some(VertexWriteOp::Delete { .. } | VertexWriteOp::SoftDelete { .. }) => {
                return Ok(None);
            }
            Some(VertexWriteOp::Restore { .. }) => {
                // Buffered Restore: surface the pre-tombstone payload, mirroring
                // what the state machine will revive at apply-time. No live
                // tombstone => Restore is a no-op, return the snapshot value.
                let revived = match engine.tombstone_of_vertex(id)? {
                    Some(record) => {
                        mvcc::get_vertex_at(engine, id, predecessor_hlc(record.deleted_at))?
                    }
                    None => mvcc::get_vertex_at(engine, id, self.start_ts)?,
                };
                self.read_set.insert(id);
                self.ssi_record_read(&vertex_lock_key(id));
                return Ok(revived);
            }
            None => {}
        }
        let lk = vertex_lock_key(id);
        self.resolve_lock_if_visible(engine, resolver, &lk, now_ms, || format!("vertex {id}"))?;
        let got = mvcc::get_vertex_at(engine, id, self.start_ts)?;
        self.read_set.insert(id);
        self.ssi_record_read(&lk);
        Ok(got)
    }

    /// Edge counterpart to [`get_vertex`](Self::get_vertex). Same
    /// four-stage read pipeline: RYW (Put/Delete/SoftDelete), buffered
    /// restore-snapshot via `tombstone_of_edge`, lock probe, MVCC
    /// snapshot. See `get_vertex` for the full semantics.
    pub fn get_edge<P: PrimaryProbe>(
        &mut self,
        engine: &BedrockEngine,
        resolver: &LockResolver<'_, P>,
        from: u64,
        edge_type: &str,
        to: u64,
        now_ms: u64,
    ) -> Result<Option<Edge>> {
        self.ensure_active()?;
        let key = (from, edge_type.to_owned(), to);
        match self.edge_writes.get(&key) {
            Some(EdgeWriteOp::Put(e)) => return Ok(Some(e.clone())),
            Some(EdgeWriteOp::Delete | EdgeWriteOp::SoftDelete { .. }) => return Ok(None),
            Some(EdgeWriteOp::Restore { .. }) => {
                let revived = match engine.tombstone_of_edge(from, edge_type, to)? {
                    Some(record) => mvcc::get_edge_at(
                        engine,
                        from,
                        edge_type,
                        to,
                        predecessor_hlc(record.deleted_at),
                    )?,
                    None => mvcc::get_edge_at(engine, from, edge_type, to, self.start_ts)?,
                };
                self.edge_read_set.insert(key);
                if let Ok(lk) = edge_lock_key(from, edge_type, to) {
                    self.ssi_record_read(&lk);
                }
                return Ok(revived);
            }
            None => {}
        }
        let lk = edge_lock_key(from, edge_type, to).map_err(TxError::from)?;
        self.resolve_lock_if_visible(engine, resolver, &lk, now_ms, || {
            format!("edge ({from}, {edge_type:?}, {to})")
        })?;
        let got = mvcc::get_edge_at(engine, from, edge_type, to, self.start_ts)?;
        self.edge_read_set.insert(key);
        self.ssi_record_read(&lk);
        Ok(got)
    }

    /// Shared lock-probe body for `get_*_lock_aware`. Skips the probe
    /// when the lock's `start_ts` is strictly in our future (its
    /// eventual commit can't land in our snapshot); otherwise dispatches
    /// through the resolver and surfaces `Pending` as a
    /// [`TxError::WriteConflict`].
    fn resolve_lock_if_visible<P: PrimaryProbe>(
        &self,
        engine: &BedrockEngine,
        resolver: &LockResolver<'_, P>,
        lock_key: &[u8],
        now_ms: u64,
        describe: impl FnOnce() -> String,
    ) -> Result<()> {
        let Some(lock) = engine.get_lock(lock_key)? else {
            self.record_lock_outcome(LockProbeOutcome::Clean);
            return Ok(());
        };
        if lock.start_ts > self.start_ts {
            // Lock belongs to a future snapshot - not visible to us, so
            // we count it as "clean" from this reader's perspective.
            self.record_lock_outcome(LockProbeOutcome::Clean);
            return Ok(());
        }
        match resolver.resolve(lock_key, &lock, now_ms)? {
            ResolveReport::Pending => {
                // Feed the deadlock detector: we are blocked by the
                // lock-holder tx. Recording this edge is what lets the
                // orchestrator tie our shard's side of a potential
                // cycle to the holder's side reported elsewhere. When a
                // probe sink is attached (CMH fast-path, ADR-006), a
                // cross-shard holder additionally fires a probe.
                if let Some(w) = &self.wait {
                    // "Cross-shard" heuristic: the holder is tracked in
                    // our local wait graph iff it was begun on this
                    // shard. Absent -> treat as remote and let the
                    // sink decide (Plan B tightens this via a real
                    // shard directory).
                    let is_local_holder = w.tx_cost_snapshot(TxId(lock.tx_id)).is_some();
                    let maybe_cross = w.record_wait_with_shard(
                        self.id,
                        lock.tx_id,
                        if is_local_holder {
                            self.local_shard
                        } else {
                            u32::MAX
                        },
                        Some(self.local_shard),
                        lock_key,
                        now_ms,
                    );
                    if let Some(cross) = maybe_cross {
                        if let Some(sink) = &self.probe_sink {
                            sink.report(cross);
                        }
                    }
                }
                self.record_lock_outcome(LockProbeOutcome::Pending);
                Err(TxError::WriteConflict(format!(
                    "{} locked by in-flight tx at start_ts={:?}",
                    describe(),
                    lock.start_ts
                )))
            }
            ResolveReport::RolledForward(_) => {
                self.record_lock_outcome(LockProbeOutcome::RolledForward);
                Ok(())
            }
            ResolveReport::RolledBack => {
                self.record_lock_outcome(LockProbeOutcome::RolledBack);
                Ok(())
            }
        }
    }

    /// Forward a lock-probe outcome to the attached sink, if any.
    /// Cheap no-op when no sink is configured.
    fn record_lock_outcome(&self, outcome: LockProbeOutcome) {
        if let Some(sink) = &self.lock_outcome_sink {
            sink.record(outcome);
        }
    }

    /// Buffer a vertex upsert. The mutation becomes visible to this
    /// transaction immediately (via read-your-writes) but is not
    /// durable until `commit`.
    pub fn put_vertex(&mut self, vertex: Vertex) -> Result<()> {
        self.ensure_active()?;
        let id = vertex.id;
        check_vertex_op_compat(self.vertex_writes.get(&id), VertexOpKind::Put, id)?;
        self.vertex_writes.insert(id, VertexWriteOp::Put(vertex));
        self.ssi_record_write(&vertex_lock_key(id));
        Ok(())
    }

    /// Buffer a hard vertex tombstone. `cascade=true` mirrors the
    /// autocommit `Rhizome.DeleteVertex` default - the apply path
    /// also tombstones every incident edge in the same batch.
    /// `cascade=false` requires the caller to have asserted that no
    /// incident edges exist (`DeleteMode::Restrict`); see
    /// [`has_incident_edges`](Self::has_incident_edges).
    pub fn delete_vertex(&mut self, id: u64, cascade: bool) -> Result<()> {
        self.ensure_active()?;
        check_vertex_op_compat(self.vertex_writes.get(&id), VertexOpKind::Delete, id)?;
        self.vertex_writes
            .insert(id, VertexWriteOp::Delete { cascade });
        self.ssi_record_write(&vertex_lock_key(id));
        Ok(())
    }

    /// buffer a soft delete. Stamps are
    /// supplied by the caller (handler picks them off the
    /// `TrueTime` oracle) so the apply path is deterministic
    /// across replicas.
    pub fn soft_delete_vertex(
        &mut self,
        id: u64,
        cascade: bool,
        deleted_at_ms: u64,
        expires_at_ms: u64,
    ) -> Result<()> {
        self.ensure_active()?;
        check_vertex_op_compat(self.vertex_writes.get(&id), VertexOpKind::SoftDelete, id)?;
        self.vertex_writes.insert(
            id,
            VertexWriteOp::SoftDelete {
                cascade,
                deleted_at_ms,
                expires_at_ms,
            },
        );
        self.ssi_record_write(&vertex_lock_key(id));
        Ok(())
    }

    /// buffer a restore-from-tombstone intent. The apply
    /// path resolves the live row from the latest version older
    /// than the tombstone - no payload is known until commit.
    pub fn restore_vertex(
        &mut self,
        id: u64,
        restore_at_ms: u64,
        expiry_check_ms: u64,
    ) -> Result<()> {
        self.ensure_active()?;
        check_vertex_op_compat(self.vertex_writes.get(&id), VertexOpKind::Restore, id)?;
        self.vertex_writes.insert(
            id,
            VertexWriteOp::Restore {
                restore_at_ms,
                expiry_check_ms,
            },
        );
        self.ssi_record_write(&vertex_lock_key(id));
        Ok(())
    }

    /// tx-aware `DeleteMode::Restrict` check. Returns
    /// `true` if the vertex has at least one incident edge after
    /// applying buffered edge writes (`Put` adds, `Delete` /
    /// `SoftDelete` remove, `Restore` is treated like `Put` for the
    /// purposes of this count - apply will resolve the actual
    /// payload).
    ///
    /// Caller (gRPC handler) decides what to do with the answer -
    /// `true` => surface `failed_precondition`, `false` => proceed
    /// with `delete_vertex(id, cascade=false)`.
    pub fn has_incident_edges(&self, engine: &BedrockEngine, id: u64) -> Result<bool> {
        // Snapshot-pinned scan over CF_MVCC_EDGES / CF_MVCC_EDGES_IN at
        // `self.start_ts`. The earlier implementation walked the live mirror,
        // which broke SSI for `Restrict`-mode delete: it could see edges
        // committed strictly after `start_ts` (false-positive) or miss edges
        // soft-deleted before `start_ts` whose live row is gone (false-negative).
        let out =
            bedrock::mvcc::scan_out_edges_at(engine, id, self.start_ts).map_err(TxError::from)?;
        let inc =
            bedrock::mvcc::scan_in_edges_at(engine, id, self.start_ts).map_err(TxError::from)?;

        // Adjustment from this tx's buffered edge ops.
        let mut adj_add: HashSet<(u64, String, u64)> = HashSet::new();
        let mut adj_remove: HashSet<(u64, String, u64)> = HashSet::new();
        for (key, op) in &self.edge_writes {
            if key.0 != id && key.2 != id {
                continue;
            }
            match op {
                EdgeWriteOp::Put(_) | EdgeWriteOp::Restore { .. } => {
                    adj_add.insert(key.clone());
                    adj_remove.remove(key);
                }
                EdgeWriteOp::Delete | EdgeWriteOp::SoftDelete { .. } => {
                    adj_remove.insert(key.clone());
                    adj_add.remove(key);
                }
            }
        }

        // Live edges keyed by (from, edge_type, to) for set ops.
        let mut live: HashSet<(u64, String, u64)> = HashSet::new();
        for e in out.iter().chain(inc.iter()) {
            live.insert((e.from, e.edge_type.clone(), e.to));
        }
        for k in &adj_add {
            live.insert(k.clone());
        }
        for k in &adj_remove {
            live.remove(k);
        }
        Ok(!live.is_empty())
    }

    /// Buffer an edge upsert.
    pub fn put_edge(&mut self, edge: Edge) -> Result<()> {
        self.ensure_active()?;
        let key = (edge.from, edge.edge_type.clone(), edge.to);
        let lk = edge_lock_key(edge.from, &edge.edge_type, edge.to).map_err(TxError::from)?;
        check_edge_op_compat(
            self.edge_writes.get(&key),
            EdgeOpKind::Put,
            edge.from,
            &edge.edge_type,
            edge.to,
        )?;
        self.edge_writes.insert(key, EdgeWriteOp::Put(edge));
        self.ssi_record_write(&lk);
        Ok(())
    }

    /// Buffer an edge tombstone.
    pub fn delete_edge(&mut self, from: u64, edge_type: &str, to: u64) -> Result<()> {
        self.ensure_active()?;
        let key = (from, edge_type.to_owned(), to);
        let lk = edge_lock_key(from, edge_type, to).map_err(TxError::from)?;
        check_edge_op_compat(
            self.edge_writes.get(&key),
            EdgeOpKind::Delete,
            from,
            edge_type,
            to,
        )?;
        self.edge_writes.insert(key, EdgeWriteOp::Delete);
        self.ssi_record_write(&lk);
        Ok(())
    }

    /// buffer a soft edge delete.
    pub fn soft_delete_edge(
        &mut self,
        from: u64,
        edge_type: &str,
        to: u64,
        deleted_at_ms: u64,
        expires_at_ms: u64,
    ) -> Result<()> {
        self.ensure_active()?;
        let key = (from, edge_type.to_owned(), to);
        let lk = edge_lock_key(from, edge_type, to).map_err(TxError::from)?;
        check_edge_op_compat(
            self.edge_writes.get(&key),
            EdgeOpKind::SoftDelete,
            from,
            edge_type,
            to,
        )?;
        self.edge_writes.insert(
            key,
            EdgeWriteOp::SoftDelete {
                deleted_at_ms,
                expires_at_ms,
            },
        );
        self.ssi_record_write(&lk);
        Ok(())
    }

    /// buffer an edge restore-from-tombstone intent.
    pub fn restore_edge(
        &mut self,
        from: u64,
        edge_type: &str,
        to: u64,
        restore_at_ms: u64,
        expiry_check_ms: u64,
    ) -> Result<()> {
        self.ensure_active()?;
        let key = (from, edge_type.to_owned(), to);
        let lk = edge_lock_key(from, edge_type, to).map_err(TxError::from)?;
        check_edge_op_compat(
            self.edge_writes.get(&key),
            EdgeOpKind::Restore,
            from,
            edge_type,
            to,
        )?;
        self.edge_writes.insert(
            key,
            EdgeWriteOp::Restore {
                restore_at_ms,
                expiry_check_ms,
            },
        );
        self.ssi_record_write(&lk);
        Ok(())
    }

    /// drain the buffered vertex/edge writes as a flat
    /// `Vec<Op>` (proto-level), clearing the per-tx buffers in the
    /// process. Used by the raft-bridged commit path
    /// (`TxRegistry::commit`): the resulting ops are packed into a
    /// `WriteCommand`, proposed through raft, and applied uniformly
    /// across all replicas via the state machine - same dispatch as
    /// autocommit writes (`Rhizome.CreateVertex`, etc.).
    ///
    /// Order is deterministic (vertices sorted by id, then edges
    /// sorted by `(from, edge_type, to)`) so two replicas building a
    /// `WriteCommand` from the same buffered state produce
    /// byte-identical proto payloads - matters when the raft entry
    /// is checksummed by the snapshot bundler.
    ///
    /// covers all four `VertexWriteOp` / `EdgeWriteOp`
    /// shapes - `Put` / hard `Delete` / `SoftDelete` / `Restore` - so the
    /// gRPC handler never needs an `Unimplemented` fallback for
    /// tx-bound writes. `cascade` is taken from the buffered op.
    /// Soft-delete and restore timestamps are stamped by the
    /// handler before the buffered op was inserted, so apply is
    /// deterministic across replicas.
    pub fn drain_writes_into_ops(&mut self) -> Vec<Op> {
        let mut vertex_keys: Vec<u64> = self.vertex_writes.keys().copied().collect();
        vertex_keys.sort_unstable();
        let mut edge_keys: Vec<(u64, String, u64)> = self.edge_writes.keys().cloned().collect();
        edge_keys.sort_unstable_by(|a, b| (a.0, &a.1, a.2).cmp(&(b.0, &b.1, b.2)));

        let mut ops: Vec<Op> = Vec::with_capacity(vertex_keys.len() + edge_keys.len());
        for id in &vertex_keys {
            let op = self
                .vertex_writes
                .remove(id)
                .expect("key from snapshot must still be present");
            let kind = match op {
                VertexWriteOp::Put(v) => Kind::PutVertex(v),
                VertexWriteOp::Delete { cascade } => {
                    Kind::DeleteVertex(VertexDelete { id: *id, cascade })
                }
                VertexWriteOp::SoftDelete {
                    cascade,
                    deleted_at_ms,
                    expires_at_ms,
                } => Kind::SoftDeleteVertex(SoftDeleteVertex {
                    id: *id,
                    cascade,
                    deleted_at_ms,
                    expires_at_ms,
                }),
                VertexWriteOp::Restore {
                    restore_at_ms,
                    expiry_check_ms,
                } => Kind::RestoreVertex(RestoreVertexOp {
                    id: *id,
                    restore_at_ms,
                    expiry_check_ms,
                }),
            };
            ops.push(Op { kind: Some(kind) });
        }
        for key in &edge_keys {
            let op = self
                .edge_writes
                .remove(key)
                .expect("key from snapshot must still be present");
            let kind = match op {
                EdgeWriteOp::Put(e) => Kind::PutEdge(e),
                EdgeWriteOp::Delete => Kind::DeleteEdge(EdgeDelete {
                    from: key.0,
                    to: key.2,
                    edge_type: key.1.clone(),
                }),
                EdgeWriteOp::SoftDelete {
                    deleted_at_ms,
                    expires_at_ms,
                } => Kind::SoftDeleteEdge(SoftDeleteEdge {
                    from: key.0,
                    to: key.2,
                    edge_type: key.1.clone(),
                    deleted_at_ms,
                    expires_at_ms,
                }),
                EdgeWriteOp::Restore {
                    restore_at_ms,
                    expiry_check_ms,
                } => Kind::RestoreEdge(RestoreEdgeOp {
                    from: key.0,
                    to: key.2,
                    edge_type: key.1.clone(),
                    restore_at_ms,
                    expiry_check_ms,
                }),
            };
            ops.push(Op { kind: Some(kind) });
        }
        ops
    }

    /// Flush the write buffer to the MVCC CFs at `commit_ts` in one
    /// atomic batch. On success the transaction becomes `Committed`
    /// and cannot be used again.
    ///
    /// Read-only transactions (empty write set) commit as a no-op but
    /// still transition state and record `commit_ts` so upstream
    /// bookkeeping (the `TxManager`) can treat all commits uniformly.
    ///
    /// **Bypasses raft.** Used by autocommit-only test paths and the
    /// legacy single-engine API. The production interactive-tx
    /// commit goes through `TxRegistry::commit` which propose's a
    /// `WriteCommand` through raft and then calls
    /// `TxManager::finalize_commit`
    ///
    /// Legacy path supports only `Put` and hard `Delete` shapes.
    /// `SoftDelete` / `Restore` require the SM apply pipeline
    /// (versioned tombstone CF + restore-from-MVCC), which `bedrock`
    /// exposes as engine-level methods (not `GraphBatch`) - they're
    /// not atomic with batch'd put/delete. Mixing them through this
    /// path returns `InvalidState`. Production has no such mix
    /// because it propose's a single `WriteCommand` through raft
    /// and the SM dispatches per-op.
    pub fn commit(mut self, engine: &BedrockEngine, commit_ts: Hlc) -> Result<Hlc> {
        self.ensure_active()?;
        if commit_ts < self.start_ts {
            return Err(TxError::InvalidState(format!(
                "commit_ts {commit_ts:?} precedes start_ts {:?}",
                self.start_ts
            )));
        }

        if !self.vertex_writes.is_empty() || !self.edge_writes.is_empty() {
            // Flush through `GraphBatch` so every commit refreshes both
            // the MVCC CFs and the live materialised views atomically.
            let mut batch = engine.batch();
            for (id, op) in &self.vertex_writes {
                match op {
                    VertexWriteOp::Put(v) => {
                        batch.put_vertex_versioned(v, commit_ts)?;
                    }
                    VertexWriteOp::Delete { cascade } => {
                        if *cascade {
                            batch.delete_vertex_versioned_cascade(*id, commit_ts)?;
                        } else {
                            batch.delete_vertex_versioned(*id, commit_ts)?;
                        }
                    }
                    VertexWriteOp::SoftDelete { .. } | VertexWriteOp::Restore { .. } => {
                        return Err(TxError::InvalidState(
                            "tx legacy commit path doesn't support SoftDelete/Restore - \
                             use TxRegistry::commit (raft path)"
                                .into(),
                        ));
                    }
                }
            }
            for ((from, et, to), op) in &self.edge_writes {
                match op {
                    EdgeWriteOp::Put(e) => {
                        batch.put_edge_versioned(e, commit_ts)?;
                    }
                    EdgeWriteOp::Delete => {
                        batch.delete_edge_versioned(*from, et, *to, commit_ts)?;
                    }
                    EdgeWriteOp::SoftDelete { .. } | EdgeWriteOp::Restore { .. } => {
                        return Err(TxError::InvalidState(
                            "tx legacy commit path doesn't support SoftDelete/Restore - \
                             use TxRegistry::commit (raft path)"
                                .into(),
                        ));
                    }
                }
            }
            engine.apply(batch)?;
        }

        self.state = TxState::Committed;
        self.commit_ts = Some(commit_ts);
        Ok(commit_ts)
    }

    /// Abandon the transaction. No storage writes happen and the
    /// write buffer is dropped.
    pub fn abort(mut self) {
        self.state = TxState::Aborted;
        self.vertex_writes.clear();
        self.edge_writes.clear();
    }

    /// Transition this transaction to `Committed` at `commit_ts` without
    /// writing anything to storage. Used by the 2PC coordinator after
    /// it has durably applied the distributed commit's MVCC +
    /// `CF_WRITE` + lock-removal batch on every shard. Enforces the
    /// same state and timestamp invariants as [`commit`](Self::commit).
    pub fn mark_committed(&mut self, commit_ts: Hlc) -> Result<()> {
        self.ensure_active()?;
        if commit_ts < self.start_ts {
            return Err(TxError::InvalidState(format!(
                "commit_ts {commit_ts:?} precedes start_ts {:?}",
                self.start_ts
            )));
        }
        self.state = TxState::Committed;
        self.commit_ts = Some(commit_ts);
        self.vertex_writes.clear();
        self.edge_writes.clear();
        Ok(())
    }

    /// Transition this transaction to `Aborted` without touching
    /// storage. Counterpart to [`mark_committed`](Self::mark_committed)
    /// for the 2PC rollback path.
    pub fn mark_aborted(&mut self) {
        self.state = TxState::Aborted;
        self.vertex_writes.clear();
        self.edge_writes.clear();
    }

    pub(crate) fn ensure_active(&self) -> Result<()> {
        if !self.is_active() {
            return Err(TxError::InvalidState(format!(
                "tx {:?} is {:?}, not Active",
                self.id, self.state
            )));
        }
        // Poison check: if the orchestrator selected us as a deadlock
        // victim, every subsequent op must fail fast. The caller is
        // then expected to invoke `TxManager::abort`, which clears
        // the poison and drops the tx from the active set.
        if let Some(w) = &self.wait {
            if w.is_poisoned(self.id) {
                return Err(TxError::VictimOfDeadlock(self.id.0));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::mvcc::{get_edge_at, get_vertex_at, put_versioned_vertex};
    use bedrock::LockResolver;
    use std::time::Duration;

    fn vertex(id: u64, t: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: t.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn edge(from: u64, et: &str, to: u64) -> Edge {
        Edge {
            from,
            edge_type: et.into(),
            to,
            weight: 1.0,
            properties: vec![],
            updated_at: None,
        }
    }

    fn open() -> (tempfile::TempDir, BedrockEngine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        (dir, engine)
    }

    #[test]
    fn begin_is_active_with_empty_sets() {
        let tx = Transaction::begin(TxId(1), Hlc::new(0, 0));
        assert_eq!(tx.state(), TxState::Active);
        assert!(tx.is_active());
        assert_eq!(tx.id(), TxId(1));
        assert!(tx.read_set().is_empty());
        assert!(tx.edge_read_set().is_empty());
        assert!(tx.commit_ts().is_none());
        assert_eq!(tx.write_set_len(), 0);
    }

    #[test]
    fn read_your_writes_sees_buffered_put() {
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        let v = vertex(1, "Buffered");
        tx.put_vertex(v.clone()).unwrap();
        assert_eq!(
            tx.get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
                .unwrap()
                .unwrap(),
            v
        );
    }

    #[test]
    fn read_your_writes_sees_buffered_delete() {
        let (_d, engine) = open();
        // Commit a version at ts=10 so the snapshot would otherwise see it.
        put_versioned_vertex(&engine, 1, Hlc::new(10, 0), Some(&vertex(1, "Old"))).unwrap();

        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.delete_vertex(1, true).unwrap();
        assert!(tx
            .get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
            .unwrap()
            .is_none());
    }

    #[test]
    fn get_falls_back_to_snapshot_at_start_ts() {
        let (_d, engine) = open();
        put_versioned_vertex(&engine, 42, Hlc::new(50, 0), Some(&vertex(42, "Person"))).unwrap();

        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        let got = tx
            .get_vertex(&engine, &LockResolver::local(&engine, 0), 42, 0)
            .unwrap()
            .unwrap();
        assert_eq!(got, vertex(42, "Person"));
        assert!(tx.read_set().contains(&42));
    }

    #[test]
    fn snapshot_ignores_writes_after_start_ts() {
        let (_d, engine) = open();
        // Data exists at start_ts=100; a later "concurrent" write at 200.
        put_versioned_vertex(&engine, 7, Hlc::new(90, 0), Some(&vertex(7, "before"))).unwrap();

        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        // Concurrent commit happens now.
        put_versioned_vertex(&engine, 7, Hlc::new(200, 0), Some(&vertex(7, "after"))).unwrap();

        let seen = tx
            .get_vertex(&engine, &LockResolver::local(&engine, 0), 7, 0)
            .unwrap()
            .unwrap();
        assert_eq!(seen, vertex(7, "before"));
    }

    #[test]
    fn commit_flushes_writes_atomically_at_commit_ts() {
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(10, 0));
        tx.put_vertex(vertex(1, "A")).unwrap();
        tx.put_vertex(vertex(2, "B")).unwrap();
        tx.delete_vertex(3, true).unwrap();
        let commit_ts = Hlc::new(20, 0);
        let ts = tx.commit(&engine, commit_ts).unwrap();
        assert_eq!(ts, commit_ts);

        // Read at commit_ts+1 sees both puts and the tombstone.
        let read_ts = Hlc::new(21, 0);
        assert_eq!(
            get_vertex_at(&engine, 1, read_ts).unwrap().unwrap(),
            vertex(1, "A")
        );
        assert_eq!(
            get_vertex_at(&engine, 2, read_ts).unwrap().unwrap(),
            vertex(2, "B")
        );
        assert!(get_vertex_at(&engine, 3, read_ts).unwrap().is_none());
    }

    #[test]
    fn commit_empty_tx_is_noop_but_transitions_state() {
        let (_d, engine) = open();
        let tx = Transaction::begin(TxId(1), Hlc::new(10, 0));
        let ts = tx.commit(&engine, Hlc::new(20, 0)).unwrap();
        assert_eq!(ts, Hlc::new(20, 0));
    }

    #[test]
    fn commit_before_start_ts_is_rejected() {
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.put_vertex(vertex(1, "X")).unwrap();
        let err = tx.commit(&engine, Hlc::new(50, 0)).unwrap_err();
        assert!(matches!(err, TxError::InvalidState(_)));
    }

    #[test]
    fn abort_drops_writes() {
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(10, 0));
        tx.put_vertex(vertex(1, "ghost")).unwrap();
        tx.abort();
        // Nothing was written at any ts.
        assert!(get_vertex_at(&engine, 1, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
    }

    // ---------- Edge tx lifecycle ----------------------------------

    #[test]
    fn put_edge_read_your_writes() {
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        let e = edge(1, "KNOWS", 2);
        tx.put_edge(e.clone()).unwrap();
        assert_eq!(
            tx.get_edge(&engine, &LockResolver::local(&engine, 0), 1, "KNOWS", 2, 0)
                .unwrap()
                .unwrap(),
            e
        );
        assert_eq!(tx.buffered_edge(1, "KNOWS", 2), Some(&e));
    }

    #[test]
    fn delete_edge_read_your_writes() {
        let (_d, engine) = open();
        let mut batch = engine.batch();
        batch
            .put_edge_versioned(&edge(1, "KNOWS", 2), Hlc::new(10, 0))
            .unwrap();
        engine.apply(batch).unwrap();

        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.delete_edge(1, "KNOWS", 2).unwrap();
        assert!(tx
            .get_edge(&engine, &LockResolver::local(&engine, 0), 1, "KNOWS", 2, 0)
            .unwrap()
            .is_none());
    }

    #[test]
    fn get_edge_falls_back_to_snapshot() {
        let (_d, engine) = open();
        let mut batch = engine.batch();
        batch
            .put_edge_versioned(&edge(1, "KNOWS", 2), Hlc::new(50, 0))
            .unwrap();
        engine.apply(batch).unwrap();

        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        let got = tx
            .get_edge(&engine, &LockResolver::local(&engine, 0), 1, "KNOWS", 2, 0)
            .unwrap()
            .unwrap();
        assert_eq!(got, edge(1, "KNOWS", 2));
        assert!(tx
            .edge_read_set()
            .contains(&(1_u64, "KNOWS".to_string(), 2_u64)));
    }

    #[test]
    fn commit_flushes_edge_writes() {
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(10, 0));
        tx.put_edge(edge(1, "KNOWS", 2)).unwrap();
        tx.put_edge(edge(1, "KNOWS", 3)).unwrap();
        tx.delete_edge(1, "GHOSTS", 99).unwrap();
        let commit_ts = Hlc::new(20, 0);
        tx.commit(&engine, commit_ts).unwrap();

        let read_ts = Hlc::new(21, 0);
        assert_eq!(
            get_edge_at(&engine, 1, "KNOWS", 2, read_ts)
                .unwrap()
                .unwrap(),
            edge(1, "KNOWS", 2)
        );
        assert_eq!(
            get_edge_at(&engine, 1, "KNOWS", 3, read_ts)
                .unwrap()
                .unwrap(),
            edge(1, "KNOWS", 3)
        );
        assert!(get_edge_at(&engine, 1, "GHOSTS", 99, read_ts)
            .unwrap()
            .is_none());
    }

    #[test]
    fn commit_flushes_vertex_and_edge_atomically() {
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(10, 0));
        tx.put_vertex(vertex(1, "A")).unwrap();
        tx.put_vertex(vertex(2, "B")).unwrap();
        tx.put_edge(edge(1, "KNOWS", 2)).unwrap();
        assert_eq!(tx.write_set_len(), 3);

        let commit_ts = Hlc::new(20, 0);
        tx.commit(&engine, commit_ts).unwrap();

        let read_ts = Hlc::new(21, 0);
        assert!(get_vertex_at(&engine, 1, read_ts).unwrap().is_some());
        assert!(get_vertex_at(&engine, 2, read_ts).unwrap().is_some());
        assert_eq!(
            get_edge_at(&engine, 1, "KNOWS", 2, read_ts)
                .unwrap()
                .unwrap(),
            edge(1, "KNOWS", 2)
        );
    }

    #[test]
    fn write_intents_yields_vertex_and_edge_keys() {
        let mut tx = Transaction::begin(TxId(1), Hlc::new(0, 0));
        tx.put_vertex(vertex(5, "V")).unwrap();
        tx.delete_edge(10, "R", 20).unwrap();
        let intents: Vec<_> = tx.write_intents().collect();
        assert_eq!(intents.len(), 2);
        let has_vertex = intents
            .iter()
            .any(|(k, kind)| matches!(k, IntentKey::Vertex(5)) && *kind == WriteKind::Put);
        let has_edge = intents.iter().any(|(k, kind)| {
            matches!(
                k,
                IntentKey::Edge { from: 10, edge_type, to: 20 } if edge_type == "R"
            ) && *kind == WriteKind::Delete
        });
        assert!(has_vertex);
        assert!(has_edge);
    }

    #[test]
    fn intent_key_produces_stable_lock_key() {
        let v = IntentKey::Vertex(42).lock_key().unwrap();
        assert_eq!(v, bedrock::lock::vertex_lock_key(42).to_vec());
        let e = IntentKey::Edge {
            from: 1,
            edge_type: "KNOWS".into(),
            to: 2,
        }
        .lock_key()
        .unwrap();
        assert_eq!(e, bedrock::lock::edge_lock_key(1, "KNOWS", 2).unwrap());
    }

    // ---------- Lock-aware reads (Percolator) ----------------------

    mod lock_aware_reads {
        use super::*;
        use bedrock::lock::{edge_lock_key, vertex_lock_key, LockMeta, LockOp};
        use bedrock::resolver::{LocalPrimaryProbe, LockResolver};
        use bedrock::value;
        use bedrock::write_col::{WriteMeta, WriteOp as BWO};

        fn plant_lock(
            engine: &BedrockEngine,
            id: u64,
            v: &Vertex,
            start_ts: Hlc,
            ttl_ms: u64,
        ) -> Vec<u8> {
            let lk = vertex_lock_key(id).to_vec();
            let mut b = engine.batch();
            b.buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.clone(),
                    start_ts,
                    tx_id: 42,
                    ttl_expires_ms: ttl_ms,
                    op: LockOp::Put(value::encode_vertex(v)),
                },
            )
            .unwrap();
            engine.apply(b).unwrap();
            lk
        }

        fn plant_edge_lock(
            engine: &BedrockEngine,
            e: &Edge,
            start_ts: Hlc,
            ttl_ms: u64,
        ) -> Vec<u8> {
            let lk = edge_lock_key(e.from, &e.edge_type, e.to).unwrap();
            let mut b = engine.batch();
            b.buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.clone(),
                    start_ts,
                    tx_id: 77,
                    ttl_expires_ms: ttl_ms,
                    op: LockOp::Put(value::encode_edge(e)),
                },
            )
            .unwrap();
            engine.apply(b).unwrap();
            lk
        }

        #[test]
        fn no_lock_present_reads_like_normal_snapshot() {
            let (_d, engine) = open();
            put_versioned_vertex(&engine, 1, Hlc::new(50, 0), Some(&vertex(1, "v"))).unwrap();

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let got = tx.get_vertex(&engine, &resolver, 1, 0).unwrap();
            assert_eq!(got, Some(vertex(1, "v")));
            assert!(tx.read_set().contains(&1));
        }

        #[test]
        fn future_lock_does_not_block_reader() {
            // Lock.start_ts > reader.start_ts: the owning tx started
            // strictly after our snapshot, so its eventual commit_ts
            // cannot land in our past. We must skip the probe and
            // read through.
            let (_d, engine) = open();
            put_versioned_vertex(&engine, 1, Hlc::new(50, 0), Some(&vertex(1, "v"))).unwrap();
            plant_lock(&engine, 1, &vertex(1, "pending"), Hlc::new(500, 0), 0);

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let got = tx.get_vertex(&engine, &resolver, 1, 0).unwrap();
            assert_eq!(got, Some(vertex(1, "v")));
            // Lock preserved; resolver was not invoked.
            assert!(engine.has_lock(vertex_lock_key(1).as_slice()).unwrap());
        }

        #[test]
        fn pending_visible_lock_surfaces_write_conflict() {
            let (_d, engine) = open();
            plant_lock(&engine, 1, &vertex(1, "pending"), Hlc::new(50, 0), 0);

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let err = tx.get_vertex(&engine, &resolver, 1, 0).unwrap_err();
            assert!(matches!(err, TxError::WriteConflict(_)));
            // Lock still held - resolver reported Pending.
            assert!(engine.has_lock(vertex_lock_key(1).as_slice()).unwrap());
        }

        #[test]
        fn committed_orphan_rolls_forward_before_snapshot_read() {
            // Plant a lock that has already been committed (CF_WRITE
            // row present but lock not deleted yet). The read must
            // roll forward and then see the now-visible MVCC version
            // - commit_ts <= reader.start_ts so the rolled-forward
            // write is in our snapshot.
            let (_d, engine) = open();
            let start_ts = Hlc::new(50, 0);
            let commit_ts = Hlc::new(80, 0);
            let v = vertex(1, "committed-via-roll-forward");
            let lk = plant_lock(&engine, 1, &v, start_ts, 0);

            let mut b = engine.batch();
            b.buffer_write_put(
                &lk,
                commit_ts,
                WriteMeta {
                    op: BWO::Put,
                    start_ts,
                },
            )
            .unwrap();
            engine.apply(b).unwrap();

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let got = tx.get_vertex(&engine, &resolver, 1, 0).unwrap();
            assert_eq!(got, Some(v));
            // Lock was cleared by the resolver.
            assert!(!engine.has_lock(&lk).unwrap());
        }

        #[test]
        fn aborted_orphan_clears_lock_and_reads_prior_snapshot() {
            // Seed a live value, plant a never-committed lock with
            // expired TTL. The reader resolves it as Aborted, clears
            // the lock, and returns the seeded value.
            let (_d, engine) = open();
            put_versioned_vertex(&engine, 1, Hlc::new(10, 0), Some(&vertex(1, "old"))).unwrap();
            let lk = plant_lock(&engine, 1, &vertex(1, "ghost"), Hlc::new(50, 0), 1_000);

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            // now_ms = 5_000 > ttl 1_000 -> Aborted.
            let got = tx.get_vertex(&engine, &resolver, 1, 5_000).unwrap();
            assert_eq!(got, Some(vertex(1, "old")));
            assert!(!engine.has_lock(&lk).unwrap());
        }

        // ---------- Lock-probe outcome observability --------

        #[derive(Default)]
        struct RecordingOutcomeSink {
            outcomes: std::sync::Mutex<Vec<LockProbeOutcome>>,
        }

        impl LockProbeOutcomeSink for RecordingOutcomeSink {
            fn record(&self, outcome: LockProbeOutcome) {
                self.outcomes.lock().unwrap().push(outcome);
            }
        }

        fn outcomes_of(sink: &RecordingOutcomeSink) -> Vec<LockProbeOutcome> {
            sink.outcomes.lock().unwrap().clone()
        }

        #[test]
        fn outcome_sink_fires_clean_when_no_lock() {
            let (_d, engine) = open();
            put_versioned_vertex(&engine, 1, Hlc::new(50, 0), Some(&vertex(1, "v"))).unwrap();
            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));

            let sink: Arc<RecordingOutcomeSink> = Arc::new(RecordingOutcomeSink::default());
            let mut tx =
                Transaction::begin(TxId(1), Hlc::new(100, 0)).with_lock_outcome_sink(sink.clone());
            let _ = tx.get_vertex(&engine, &resolver, 1, 0).unwrap();

            assert_eq!(outcomes_of(&sink), vec![LockProbeOutcome::Clean]);
        }

        #[test]
        fn outcome_sink_fires_clean_when_future_lock() {
            // Lock.start_ts > reader.start_ts => skipped, counted as Clean.
            let (_d, engine) = open();
            put_versioned_vertex(&engine, 1, Hlc::new(50, 0), Some(&vertex(1, "v"))).unwrap();
            plant_lock(&engine, 1, &vertex(1, "pending"), Hlc::new(500, 0), 0);
            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));

            let sink: Arc<RecordingOutcomeSink> = Arc::new(RecordingOutcomeSink::default());
            let mut tx =
                Transaction::begin(TxId(1), Hlc::new(100, 0)).with_lock_outcome_sink(sink.clone());
            let _ = tx.get_vertex(&engine, &resolver, 1, 0).unwrap();

            assert_eq!(outcomes_of(&sink), vec![LockProbeOutcome::Clean]);
        }

        #[test]
        fn outcome_sink_fires_pending_on_in_flight_lock() {
            let (_d, engine) = open();
            plant_lock(&engine, 1, &vertex(1, "pending"), Hlc::new(50, 0), 0);
            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));

            let sink: Arc<RecordingOutcomeSink> = Arc::new(RecordingOutcomeSink::default());
            let mut tx =
                Transaction::begin(TxId(1), Hlc::new(100, 0)).with_lock_outcome_sink(sink.clone());
            let err = tx.get_vertex(&engine, &resolver, 1, 0).unwrap_err();
            assert!(matches!(err, TxError::WriteConflict(_)));

            assert_eq!(outcomes_of(&sink), vec![LockProbeOutcome::Pending]);
        }

        #[test]
        fn outcome_sink_fires_rolled_forward_on_committed_orphan() {
            let (_d, engine) = open();
            let start_ts = Hlc::new(50, 0);
            let commit_ts = Hlc::new(80, 0);
            let v = vertex(1, "committed");
            let lk = plant_lock(&engine, 1, &v, start_ts, 0);
            let mut b = engine.batch();
            b.buffer_write_put(
                &lk,
                commit_ts,
                WriteMeta {
                    op: BWO::Put,
                    start_ts,
                },
            )
            .unwrap();
            engine.apply(b).unwrap();
            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));

            let sink: Arc<RecordingOutcomeSink> = Arc::new(RecordingOutcomeSink::default());
            let mut tx =
                Transaction::begin(TxId(1), Hlc::new(100, 0)).with_lock_outcome_sink(sink.clone());
            let _ = tx.get_vertex(&engine, &resolver, 1, 0).unwrap();

            assert_eq!(outcomes_of(&sink), vec![LockProbeOutcome::RolledForward]);
        }

        #[test]
        fn outcome_sink_fires_rolled_back_on_aborted_orphan() {
            let (_d, engine) = open();
            put_versioned_vertex(&engine, 1, Hlc::new(10, 0), Some(&vertex(1, "old"))).unwrap();
            plant_lock(&engine, 1, &vertex(1, "ghost"), Hlc::new(50, 0), 1_000);
            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));

            let sink: Arc<RecordingOutcomeSink> = Arc::new(RecordingOutcomeSink::default());
            let mut tx =
                Transaction::begin(TxId(1), Hlc::new(100, 0)).with_lock_outcome_sink(sink.clone());
            let _ = tx.get_vertex(&engine, &resolver, 1, 5_000).unwrap();

            assert_eq!(outcomes_of(&sink), vec![LockProbeOutcome::RolledBack]);
        }

        // ---------- Edge lock-aware reads --------------------------

        #[test]
        fn edge_future_lock_does_not_block_reader() {
            let (_d, engine) = open();
            let mut b = engine.batch();
            b.put_edge_versioned(&edge(1, "KNOWS", 2), Hlc::new(50, 0))
                .unwrap();
            engine.apply(b).unwrap();

            plant_edge_lock(&engine, &edge(1, "KNOWS", 2), Hlc::new(500, 0), 0);

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let got = tx.get_edge(&engine, &resolver, 1, "KNOWS", 2, 0).unwrap();
            assert_eq!(got, Some(edge(1, "KNOWS", 2)));
            assert!(engine
                .has_lock(&edge_lock_key(1, "KNOWS", 2).unwrap())
                .unwrap());
        }

        #[test]
        fn edge_pending_visible_lock_surfaces_write_conflict() {
            let (_d, engine) = open();
            plant_edge_lock(&engine, &edge(1, "KNOWS", 2), Hlc::new(50, 0), 0);

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let err = tx
                .get_edge(&engine, &resolver, 1, "KNOWS", 2, 0)
                .unwrap_err();
            assert!(matches!(err, TxError::WriteConflict(_)));
            assert!(engine
                .has_lock(&edge_lock_key(1, "KNOWS", 2).unwrap())
                .unwrap());
        }

        #[test]
        fn edge_committed_orphan_rolls_forward_before_read() {
            let (_d, engine) = open();
            let start_ts = Hlc::new(50, 0);
            let commit_ts = Hlc::new(80, 0);
            let e = edge(1, "KNOWS", 2);
            let lk = plant_edge_lock(&engine, &e, start_ts, 0);

            let mut b = engine.batch();
            b.buffer_write_put(
                &lk,
                commit_ts,
                WriteMeta {
                    op: BWO::Put,
                    start_ts,
                },
            )
            .unwrap();
            engine.apply(b).unwrap();

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let got = tx.get_edge(&engine, &resolver, 1, "KNOWS", 2, 0).unwrap();
            assert_eq!(got, Some(e));
            assert!(!engine.has_lock(&lk).unwrap());
        }

        #[test]
        fn edge_aborted_orphan_clears_lock_and_reads_prior_snapshot() {
            let (_d, engine) = open();
            let mut b = engine.batch();
            b.put_edge_versioned(&edge(1, "KNOWS", 2), Hlc::new(10, 0))
                .unwrap();
            engine.apply(b).unwrap();

            let ghost = Edge {
                from: 1,
                edge_type: "KNOWS".into(),
                to: 2,
                weight: 99.0,
                properties: vec![],
                updated_at: None,
            };
            let lk = plant_edge_lock(&engine, &ghost, Hlc::new(50, 0), 1_000);

            let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
            let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
            let got = tx
                .get_edge(&engine, &resolver, 1, "KNOWS", 2, 5_000)
                .unwrap();
            // Aborted -> falls back to the prior snapshot (weight 1.0, not 99.0).
            assert_eq!(got, Some(edge(1, "KNOWS", 2)));
            assert!(!engine.has_lock(&lk).unwrap());
        }
    }

    #[test]
    fn ops_on_non_active_tx_fail() {
        // `commit` and `abort` both consume `self`, so the only way to
        // drive a non-Active tx into a method is to force its state
        // inline - which we can do from the test module since we own
        // the type's fields.
        let (_d, engine) = open();
        let mut tx = Transaction::begin(TxId(1), Hlc::new(10, 0));
        tx.state = TxState::Aborted;

        assert!(matches!(
            tx.put_vertex(vertex(1, "x")).unwrap_err(),
            TxError::InvalidState(_)
        ));
        assert!(matches!(
            tx.delete_vertex(1, true).unwrap_err(),
            TxError::InvalidState(_)
        ));
        assert!(matches!(
            tx.put_edge(edge(1, "R", 2)).unwrap_err(),
            TxError::InvalidState(_)
        ));
        assert!(matches!(
            tx.delete_edge(1, "R", 2).unwrap_err(),
            TxError::InvalidState(_)
        ));
        assert!(matches!(
            tx.get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
                .unwrap_err(),
            TxError::InvalidState(_)
        ));
        assert!(matches!(
            tx.get_edge(&engine, &LockResolver::local(&engine, 0), 1, "R", 2, 0)
                .unwrap_err(),
            TxError::InvalidState(_)
        ));
        assert!(matches!(
            tx.commit(&engine, Hlc::new(20, 0)).unwrap_err(),
            TxError::InvalidState(_)
        ));
    }

    // tests pin the new
    // semantics introduced in 2026-05-07. Pre-existing
    // round-trip integration coverage in
    // `rhizome-node/tests/tx_writes_through_raft.rs` exercises
    // the apply path; these exercise the buffer-level decisions.

    /// `Put` followed by `Restore` for the same id is incoherent
    /// (the buffered `Put` hasn't reached storage, so there's nothing
    /// to restore from). Must surface as `ConstraintViolation`.
    #[test]
    fn buffered_put_then_restore_raises_constraint_violation() {
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.put_vertex(vertex(7, "Person")).unwrap();
        let err = tx.restore_vertex(7, 200, 300).unwrap_err();
        assert!(
            matches!(err, TxError::ConstraintViolation(_)),
            "expected ConstraintViolation, got {err:?}"
        );
    }

    /// Reverse direction: `Restore` then `Put` for the same id
    /// - the `Put` would silently discard whatever the apply path
    /// computes from the tombstone. Same `ConstraintViolation`.
    #[test]
    fn buffered_restore_then_put_raises_constraint_violation() {
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.restore_vertex(7, 200, 300).unwrap();
        let err = tx.put_vertex(vertex(7, "Person")).unwrap_err();
        assert!(
            matches!(err, TxError::ConstraintViolation(_)),
            "expected ConstraintViolation, got {err:?}"
        );
    }

    /// The seven valid Write/Restore pairs that *must* still flow
    /// through. The `Put -> Delete` path is the canonical "buffered
    /// then dropped" pattern; the `SoftDelete -> Restore` path is
    /// the canonical "soft-delete then change my mind" within the
    /// same tx. Both have to keep working.
    #[test]
    fn buffered_valid_pairs_are_accepted() {
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.put_vertex(vertex(1, "A")).unwrap();
        tx.delete_vertex(1, true).unwrap(); // Put -> Delete: ok

        tx.soft_delete_vertex(2, false, 200, 300).unwrap();
        tx.restore_vertex(2, 250, 350).unwrap(); // SoftDelete -> Restore: ok

        tx.delete_vertex(3, false).unwrap();
        tx.put_vertex(vertex(3, "C")).unwrap(); // Delete -> Put: ok

        tx.put_vertex(vertex(4, "D")).unwrap();
        tx.put_vertex(vertex(4, "D'")).unwrap(); // Put -> Put: ok
    }

    /// After a buffered `Restore`, `tx.get_vertex` must surface the
    /// pre-tombstone payload - the same payload the apply path resolves from
    /// `mvcc::get_vertex_at(predecessor(deleted_at))`. An earlier implementation
    /// fell through to MVCC at `start_ts` and returned `None` because the live
    /// mirror had been soft-deleted, breaking RYW for the restored row.
    #[test]
    fn buffered_restore_surfaces_pre_tombstone_payload_via_ryw() {
        let (_d, engine) = open();
        // Stage 1: write a live vertex, then soft-delete it - both
        // commits land before the tx opens.
        engine
            .upsert_vertex(&vertex(7, "Pre-Tombstone"), Hlc::new(10, 0))
            .unwrap();
        engine
            .soft_delete_vertex(7, Hlc::new(20, 0), Duration::from_secs(60))
            .unwrap();
        // Sanity: snapshot at any ts >= deleted_at sees None (live
        // row gone, MVCC tombstone covers up to `deleted_at`).
        assert!(get_vertex_at(&engine, 7, Hlc::new(100, 0))
            .unwrap()
            .is_none());

        // Stage 2: open a tx after the soft-delete, queue a Restore.
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.restore_vertex(7, 110, 200).unwrap();

        // RYW must surface the pre-tombstone payload (Hlc::new(10, 0))
        // - that's the row apply will revive from MVCC.
        let got = tx
            .get_vertex(&engine, &LockResolver::local(&engine, 0), 7, 0)
            .unwrap();
        assert_eq!(
            got,
            Some(vertex(7, "Pre-Tombstone")),
            "buffered Restore must surface the pre-tombstone payload via RYW"
        );
        // The read participates in SSI - read_set populated.
        assert!(tx.read_set().contains(&7));
    }

    /// Edge case: `Restore` over an id that was never tombstoned
    /// (e.g. the caller is being defensive about a value that may
    /// have been hard-deleted by a concurrent session). Apply will
    /// be a no-op; RYW falls back to the live snapshot at
    /// `start_ts` - same shape as if no Restore had been buffered.
    #[test]
    fn buffered_restore_without_tombstone_falls_back_to_snapshot() {
        let (_d, engine) = open();
        // No tombstone written - only a live row.
        engine
            .upsert_vertex(&vertex(8, "Live"), Hlc::new(10, 0))
            .unwrap();

        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.restore_vertex(8, 110, 200).unwrap();

        let got = tx
            .get_vertex(&engine, &LockResolver::local(&engine, 0), 8, 0)
            .unwrap();
        assert_eq!(got, Some(vertex(8, "Live")));
    }

    // -------- edge-side mirrors of the buffered Put/Restore rules --------

    /// Edge case: Put -> Restore for the same `(from, et, to)` is
    /// incoherent for the same reason the vertex pair is. Must
    /// surface as `ConstraintViolation`.
    #[test]
    fn buffered_edge_put_then_restore_raises_constraint_violation() {
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.put_edge(edge(1, "KNOWS", 2)).unwrap();
        let err = tx.restore_edge(1, "KNOWS", 2, 200, 300).unwrap_err();
        assert!(
            matches!(err, TxError::ConstraintViolation(_)),
            "expected ConstraintViolation, got {err:?}"
        );
    }

    /// Edge case: the reverse direction.
    #[test]
    fn buffered_edge_restore_then_put_raises_constraint_violation() {
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.restore_edge(1, "KNOWS", 2, 200, 300).unwrap();
        let err = tx.put_edge(edge(1, "KNOWS", 2)).unwrap_err();
        assert!(
            matches!(err, TxError::ConstraintViolation(_)),
            "expected ConstraintViolation, got {err:?}"
        );
    }

    /// Edge case: the seven valid pairs flow through. Includes
    /// the `SoftDelete -> Restore` path that is the canonical
    /// "soft-delete then change my mind" sequence.
    #[test]
    fn buffered_edge_valid_pairs_are_accepted() {
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.put_edge(edge(1, "A", 2)).unwrap();
        tx.delete_edge(1, "A", 2).unwrap(); // Put -> Delete

        tx.soft_delete_edge(3, "B", 4, 200, 300).unwrap();
        tx.restore_edge(3, "B", 4, 250, 350).unwrap(); // SoftDelete -> Restore

        tx.delete_edge(5, "C", 6).unwrap();
        tx.put_edge(edge(5, "C", 6)).unwrap(); // Delete -> Put

        tx.put_edge(edge(7, "D", 8)).unwrap();
        tx.put_edge(edge(7, "D", 8)).unwrap(); // Put -> Put
    }

    /// Edge mirror: after a buffered `Restore`, `tx.get_edge` must
    /// surface the pre-tombstone payload, the same Edge SM apply
    /// will revive from MVCC. Mirrors
    /// `buffered_restore_surfaces_pre_tombstone_payload_via_ryw`
    /// for vertices.
    #[test]
    fn buffered_edge_restore_surfaces_pre_tombstone_payload_via_ryw() {
        let (_d, engine) = open();
        // Stage 1: live + soft-delete the edge before the tx opens.
        engine
            .upsert_edge(&edge(1, "KNOWS", 2), Hlc::new(10, 0))
            .unwrap();
        engine
            .soft_delete_edge(1, "KNOWS", 2, Hlc::new(20, 0), Duration::from_secs(60))
            .unwrap();
        assert!(get_edge_at(&engine, 1, "KNOWS", 2, Hlc::new(100, 0))
            .unwrap()
            .is_none());

        // Stage 2: tx opens after the soft-delete, queues a Restore.
        let mut tx = Transaction::begin(TxId(1), Hlc::new(100, 0));
        tx.restore_edge(1, "KNOWS", 2, 110, 200).unwrap();

        // RYW must surface the pre-tombstone Edge.
        let got = tx
            .get_edge(&engine, &LockResolver::local(&engine, 0), 1, "KNOWS", 2, 0)
            .unwrap();
        assert_eq!(
            got,
            Some(edge(1, "KNOWS", 2)),
            "buffered edge Restore must surface the pre-tombstone \
             payload via RYW"
        );
        // Edge read participates in SSI.
        assert!(tx
            .edge_read_set()
            .contains(&(1u64, "KNOWS".to_string(), 2u64)));
    }
}
