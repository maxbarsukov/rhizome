//! Per-shard **local wait-for graph** feeding the global deadlock
//! detector.
//!
//! # Model
//!
//! The graph tracks **directed wait edges** of the form
//! `waiter -> holder`: transaction `W` is waiting for transaction `H`
//! because `H` currently holds a Percolator lock on some key that `W`
//! tried to read (and found `Pending`) or tried to `Prepare`-lock (and
//! found already locked). Each edge is tagged with the lock key that
//! caused it, so the orchestrator can reason about cross-shard cycles
//! even when the same tx waits on different keys in different shards.
//!
//! Edges are **transient**: they are recorded the moment a blocking
//! interaction happens and cleared on `commit` / `abort` /
//! `finalize_committed` / `finalize_aborted`. A tx that never blocks
//! contributes no edges.
//!
//! # Cost bookkeeping
//!
//! Alongside the edges we keep a minimal [`TxCost`] per registered tx
//! (operation counter + start wall-clock ms). The orchestrator uses
//! this to pick a victim when it finds a cycle: "minimise
//! `op_count * age_ms`" is the standard heuristic from the
//! Chandy-Misra-Haas paper, so we ship the inputs over the wire and
//! let the aggregator decide.
//!
//! # Thread-safety
//!
//! One `Mutex<Inner>` protects the whole graph. Wait edges are a rare
//! event (only when two transactions actually race on a lock) so
//! contention on the mutex is negligible compared to the hot-path cost
//! of the storage engine. This mirrors the approach taken by
//! [`crate::ssi::ConflictGraph`].
//!
//! # What this module does **not** do
//!
//! * It does not detect cycles. Cycle detection is the orchestrator's
//!   job - shards only report edges and per-tx costs.
//! * It does not abort transactions. The orchestrator sends an
//!   `Abort(tx_id)` RPC back to the victim's coordinator shard; that
//!   RPC is handled by the node's `DeadlockService` and routed through
//!   `crate::manager::TxManager::poison`.
//! * It does not gossip edges between shards. Every shard reports to
//!   the orchestrator independently; the orchestrator is the single
//!   aggregator.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use crate::tx::TxId;

/// Per-tx bookkeeping the orchestrator needs for victim selection.
/// Kept compact so the full snapshot fits in a single `ReportWaits`
/// RPC even for hot shards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxCost {
    /// Number of transactional operations (reads + writes) run by this
    /// tx so far. Incremented via [`LocalWaitGraph::bump_ops`]. The
    /// orchestrator uses this as a proxy for "work already done" so
    /// victim selection prefers aborting the tx that has done the
    /// least.
    pub op_count: u64,
    /// Wall-clock ms (`SystemTime::now` on the shard at `begin` time)
    /// when the tx was registered. Age = `now - started_ms`.
    pub started_ms: u64,
}

/// One edge in the wait graph. `holder` is the tx identifier carried
/// in the blocking `LockMeta.tx_id` (a Percolator-global tx id), so the
/// orchestrator can follow cross-shard waits without the shard knowing
/// where the holder lives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitEdge {
    pub waiter: TxId,
    pub holder_tx_id: u64,
    pub lock_key: Vec<u8>,
    pub recorded_ms: u64,
}

/// Token returned by [`LocalWaitGraph::record_wait_with_shard`] when
/// the holder lives on a different shard. The caller - typically
/// `ProbeInitiator` in `rhizome-node` - uses it to decide whether to
/// emit a CMH probe (ADR-003 Layer 1 initiation condition).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CrossShardWait {
    pub waiter: TxId,
    pub holder_tx_id: u64,
    pub holder_shard: u32,
}

/// Sink that receives cross-shard wait notifications. Implementors
/// live outside `transaxxxtion` (typically
/// `rhizome_node::ProbeInitiator`); a `None` sink means the shard
/// opted out of CMH fast-path.
pub trait CrossShardWaitSink: Send + Sync {
    fn report(&self, wait: CrossShardWait);
}

/// Outcome of a lock probe performed on the read path of a transaction.
/// Each variant corresponds to a terminal classification of a
/// Percolator orphan-lock encounter (see ADR-003).
///
/// * `Clean` - no lock present, or the lock's `start_ts` lies after
///   the reader's snapshot (the lock can be safely ignored).
/// * `RolledForward` - the resolver detected a committed primary and
///   applied the secondary roll-forward.
/// * `RolledBack` - the resolver detected an aborted primary (or an
///   expired-without-commit lock) and applied the rollback.
/// * `Pending` - the lock holder is still in flight; the reader cannot
///   proceed and surfaces `WriteConflict` to its caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LockProbeOutcome {
    Clean,
    RolledForward,
    RolledBack,
    Pending,
}

impl LockProbeOutcome {
    /// Stable lowercase label, used by metric exporters.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::RolledForward => "rolled_forward",
            Self::RolledBack => "rolled_back",
            Self::Pending => "pending",
        }
    }
}

/// Sink that receives lock-probe outcomes on the transaction read path.
/// Wired in `rhizome-node` to a Prometheus `Family<..., Counter>` exposed
/// as `rhizome_lock_probe_outcomes_total{kind=...}`. `None` means the
/// shard opted out of observability (typical for unit tests).
pub trait LockProbeOutcomeSink: Send + Sync {
    fn record(&self, outcome: LockProbeOutcome);
}

/// Point-in-time view of the local wait graph. Shipped over gRPC to
/// the orchestrator on every reporter tick. Consumers should treat it
/// as immutable.
#[derive(Clone, Debug, Default)]
pub struct WaitSnapshot {
    pub edges: Vec<WaitEdge>,
    pub costs: Vec<(TxId, TxCost)>,
}

impl WaitSnapshot {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.edges.is_empty() && self.costs.is_empty()
    }
}

#[derive(Default)]
struct Inner {
    /// `waiter -> { holder_tx_id -> (lock_key, recorded_ms) }`. The inner
    /// map collapses duplicate edges on the same holder (each lock key
    /// keeps only its most-recent recording) so a hot retry loop can't
    /// blow up the snapshot size.
    edges: HashMap<TxId, HashMap<u64, (Vec<u8>, u64)>>,
    /// Live per-tx cost. A tx is in this map iff it has been
    /// [`register`](LocalWaitGraph::register)ed and not yet
    /// [`clear_tx`](LocalWaitGraph::clear_tx)-ed.
    costs: HashMap<TxId, TxCost>,
    /// Reverse index `holder_tx_id -> set of waiter ids`. Lets
    /// `clear_tx` wipe incoming edges in `O(|waiters on me|)` without
    /// scanning every waiter map. Kept eventually consistent with
    /// [`edges`].
    reverse: HashMap<u64, HashSet<TxId>>,
    /// Transactions the orchestrator has chosen as deadlock victims.
    /// Entries stay until the client explicitly aborts (or commits and
    /// reads the error), so a poisoned tx's next operation fails fast
    /// with [`crate::TxError::VictimOfDeadlock`].
    poisoned: HashSet<TxId>,
}

/// Thread-safe local wait-for graph. Clone via `Arc` - the graph is
/// one-per-shard and shared across every transaction the `TxManager`
/// hands out.
#[derive(Default)]
pub struct LocalWaitGraph {
    inner: Mutex<Inner>,
}

impl LocalWaitGraph {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a freshly-begun tx so it can later accumulate ops and
    /// wait-edges. Overwrites any prior entry for the same id - this
    /// is only safe because `TxManager` issues strictly-monotonic ids.
    pub fn register(&self, tx: TxId, started_ms: u64) {
        let mut inner = self.lock();
        inner.costs.insert(
            tx,
            TxCost {
                op_count: 0,
                started_ms,
            },
        );
    }

    /// Increment the op counter for `tx` by `n`. No-op if the tx has
    /// never been registered (e.g. a Snapshot-isolation read on a
    /// shard that opted out of wait-graph tracking).
    pub fn bump_ops(&self, tx: TxId, n: u64) {
        if n == 0 {
            return;
        }
        let mut inner = self.lock();
        if let Some(c) = inner.costs.get_mut(&tx) {
            c.op_count = c.op_count.saturating_add(n);
        }
    }

    /// Record that `waiter` is currently blocked on a lock owned by
    /// `holder_tx_id`. `lock_key` is the byte key stored in `CF_LOCK`
    /// (see `bedrock::lock::*_lock_key`), and `now_ms` is the caller's
    /// wall-clock at the moment the block was observed.
    ///
    /// A self-edge (`waiter.0 == holder_tx_id`) is silently dropped -
    /// a tx can't deadlock with itself. This keeps the caller from
    /// having to guard the common "we just acquired our own lock on a
    /// retry" edge case.
    pub fn record_wait(&self, waiter: TxId, holder_tx_id: u64, lock_key: &[u8], now_ms: u64) {
        if waiter.0 == holder_tx_id {
            return;
        }
        let mut inner = self.lock();
        let map = inner.edges.entry(waiter).or_default();
        map.insert(holder_tx_id, (lock_key.to_vec(), now_ms));
        inner
            .reverse
            .entry(holder_tx_id)
            .or_default()
            .insert(waiter);
    }

    /// Like [`record_wait`](Self::record_wait), but also classifies
    /// the wait by holder shard. Returns `Some(CrossShardWait)` iff
    /// the holder lives on a shard other than `local_shard`; the
    /// caller uses this token to initiate a CMH probe (see
    /// `rhizome_node::ProbeInitiator`). `local_shard = None` means
    /// the caller is not running a shard and only wants the edge
    /// recorded (used in tests).
    ///
    /// Self-edges (`waiter.0 == holder_tx_id`) are dropped as in
    /// [`record_wait`](Self::record_wait).
    pub fn record_wait_with_shard(
        &self,
        waiter: TxId,
        holder_tx_id: u64,
        holder_shard: u32,
        local_shard: Option<u32>,
        lock_key: &[u8],
        now_ms: u64,
    ) -> Option<CrossShardWait> {
        if waiter.0 == holder_tx_id {
            return None;
        }
        self.record_wait(waiter, holder_tx_id, lock_key, now_ms);
        match local_shard {
            Some(local) if local == holder_shard => None,
            _ => Some(CrossShardWait {
                waiter,
                holder_tx_id,
                holder_shard,
            }),
        }
    }

    /// Cost snapshot for `tx` in the shape `ProbeHandler` needs to
    /// append a `TxCostHop`. `None` if the tx is not registered on
    /// this shard (expected for cross-shard holders).
    #[must_use]
    pub fn tx_cost_snapshot(&self, tx: TxId) -> Option<TxCost> {
        self.lock().costs.get(&tx).copied()
    }

    /// Drop every edge and cost entry associated with `tx`, plus any
    /// outstanding poison. Called on tx finalisation (commit, abort,
    /// or after the orchestrator has ordered a deadlock-driven abort).
    pub fn clear_tx(&self, tx: TxId) {
        let mut inner = self.lock();
        inner.costs.remove(&tx);
        inner.poisoned.remove(&tx);

        // Outgoing edges: drop `tx -> *`.
        if let Some(outs) = inner.edges.remove(&tx) {
            for holder in outs.keys() {
                if let Some(set) = inner.reverse.get_mut(holder) {
                    set.remove(&tx);
                    if set.is_empty() {
                        inner.reverse.remove(holder);
                    }
                }
            }
        }

        // Incoming edges: drop `* -> tx`. The reverse index tells us
        // who was waiting on us; wipe their entries in `edges` too.
        if let Some(waiters) = inner.reverse.remove(&tx.0) {
            for waiter in waiters {
                if let Some(map) = inner.edges.get_mut(&waiter) {
                    map.remove(&tx.0);
                    if map.is_empty() {
                        inner.edges.remove(&waiter);
                    }
                }
            }
        }
    }

    /// Materialise an immutable snapshot. Edges are flattened into a
    /// `Vec<WaitEdge>` and costs into a `Vec<(TxId, TxCost)>`; both
    /// are ready to serialise directly into the `ReportWaits` RPC.
    #[must_use]
    pub fn snapshot(&self) -> WaitSnapshot {
        let inner = self.lock();
        let mut edges = Vec::new();
        for (waiter, map) in &inner.edges {
            for (holder, (lock_key, recorded_ms)) in map {
                edges.push(WaitEdge {
                    waiter: *waiter,
                    holder_tx_id: *holder,
                    lock_key: lock_key.clone(),
                    recorded_ms: *recorded_ms,
                });
            }
        }
        let costs = inner.costs.iter().map(|(k, v)| (*k, *v)).collect();
        WaitSnapshot { edges, costs }
    }

    /// Number of outgoing-edge entries - one per (waiter, holder)
    /// pair. Useful for metrics and tests.
    #[must_use]
    pub fn edge_count(&self) -> usize {
        self.lock().edges.values().map(HashMap::len).sum()
    }

    /// Number of txs currently registered (regardless of whether they
    /// have wait edges).
    #[must_use]
    pub fn tx_count(&self) -> usize {
        self.lock().costs.len()
    }

    /// Mark `tx` as a deadlock victim. Subsequent calls to
    /// [`is_poisoned`](Self::is_poisoned) return `true` until the
    /// poison is consumed by [`clear_tx`](Self::clear_tx). The
    /// orchestrator's `DeadlockService.Abort(tx_id)` handler calls
    /// this on the victim's coordinator shard.
    pub fn poison(&self, tx: TxId) {
        let mut inner = self.lock();
        inner.poisoned.insert(tx);
    }

    /// `true` iff `tx` has been poisoned and the poison has not yet
    /// been cleared. Checked by `Transaction::ensure_active` so the
    /// victim's next call fails with
    /// [`crate::TxError::VictimOfDeadlock`].
    #[must_use]
    pub fn is_poisoned(&self, tx: TxId) -> bool {
        self.lock().poisoned.contains(&tx)
    }

    /// Number of txs currently poisoned. For metrics / tests.
    #[must_use]
    pub fn poisoned_count(&self) -> usize {
        self.lock().poisoned.len()
    }

    /// `true` iff `tx` has been [`register`](Self::register)ed and not
    /// yet [`clear_tx`](Self::clear_tx)-ed. Used by the node-side
    /// `DeadlockService.Abort` handler to tell apart a poison that hit
    /// a live tx from one that landed on a tx already finalised on
    /// this shard (idempotent `already = true`).
    #[must_use]
    pub fn is_active(&self, tx: TxId) -> bool {
        self.lock().costs.contains_key(&tx)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("deadlock wait graph poisoned")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tx(id: u64) -> TxId {
        TxId(id)
    }

    fn key(bytes: &[u8]) -> Vec<u8> {
        bytes.to_vec()
    }

    #[test]
    fn new_graph_is_empty() {
        let g = LocalWaitGraph::new();
        assert_eq!(g.edge_count(), 0);
        assert_eq!(g.tx_count(), 0);
        assert!(g.snapshot().is_empty());
    }

    #[test]
    fn register_bookkeeps_cost() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 100);
        assert_eq!(g.tx_count(), 1);
        let snap = g.snapshot();
        assert_eq!(
            snap.costs,
            vec![(
                tx(1),
                TxCost {
                    op_count: 0,
                    started_ms: 100
                }
            )]
        );
    }

    #[test]
    fn bump_ops_is_additive_and_saturates() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 0);
        g.bump_ops(tx(1), 3);
        g.bump_ops(tx(1), 4);
        let snap = g.snapshot();
        assert_eq!(snap.costs[0].1.op_count, 7);

        // saturating_add on u64::MAX does not overflow.
        g.bump_ops(tx(1), u64::MAX);
        let snap = g.snapshot();
        assert_eq!(snap.costs[0].1.op_count, u64::MAX);
    }

    #[test]
    fn bump_ops_on_unregistered_is_noop() {
        let g = LocalWaitGraph::new();
        g.bump_ops(tx(99), 5);
        assert_eq!(g.tx_count(), 0);
    }

    #[test]
    fn bump_zero_is_cheap_noop() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 0);
        g.bump_ops(tx(1), 0);
        let snap = g.snapshot();
        assert_eq!(snap.costs[0].1.op_count, 0);
    }

    #[test]
    fn record_wait_adds_edge_and_indexes_reverse() {
        let g = LocalWaitGraph::new();
        g.record_wait(tx(1), 2, &key(b"k"), 100);
        assert_eq!(g.edge_count(), 1);

        let snap = g.snapshot();
        assert_eq!(snap.edges.len(), 1);
        let e = &snap.edges[0];
        assert_eq!(e.waiter, tx(1));
        assert_eq!(e.holder_tx_id, 2);
        assert_eq!(e.lock_key, b"k");
        assert_eq!(e.recorded_ms, 100);
    }

    #[test]
    fn record_wait_deduplicates_on_same_holder() {
        // Hot retry: the same waiter hits the same lock twice. The
        // snapshot must carry exactly one edge, updated with the
        // latest timestamp and key.
        let g = LocalWaitGraph::new();
        g.record_wait(tx(1), 2, &key(b"a"), 100);
        g.record_wait(tx(1), 2, &key(b"b"), 200);
        assert_eq!(g.edge_count(), 1);
        let snap = g.snapshot();
        assert_eq!(snap.edges[0].lock_key, b"b");
        assert_eq!(snap.edges[0].recorded_ms, 200);
    }

    #[test]
    fn record_wait_drops_self_edges() {
        // tx(5) can't wait for itself; the graph silently drops such
        // edges so callers don't have to special-case retries after a
        // roll-forward.
        let g = LocalWaitGraph::new();
        g.record_wait(tx(5), 5, &key(b"k"), 0);
        assert_eq!(g.edge_count(), 0);
    }

    #[test]
    fn record_wait_keeps_distinct_holders_separate() {
        let g = LocalWaitGraph::new();
        g.record_wait(tx(1), 2, &key(b"a"), 0);
        g.record_wait(tx(1), 3, &key(b"b"), 0);
        assert_eq!(g.edge_count(), 2);
    }

    #[test]
    fn clear_tx_wipes_outgoing_edges() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 0);
        g.record_wait(tx(1), 2, &key(b"k"), 0);
        g.record_wait(tx(1), 3, &key(b"k"), 0);
        g.clear_tx(tx(1));
        assert_eq!(g.edge_count(), 0);
        assert_eq!(g.tx_count(), 0);
    }

    #[test]
    fn clear_tx_wipes_incoming_edges() {
        // tx 1 waits on tx 2. When tx 2 finalises (commit/abort), its
        // lock goes away - the edge `1 -> 2` must be swept regardless
        // of whether tx 1 is still active.
        let g = LocalWaitGraph::new();
        g.register(tx(1), 0);
        g.register(tx(2), 0);
        g.record_wait(tx(1), 2, &key(b"k"), 0);
        g.clear_tx(tx(2));
        assert_eq!(g.edge_count(), 0, "incoming edge must be swept");
        // tx 1 must still be around - only its wait entry was cleared.
        assert_eq!(g.tx_count(), 1);
    }

    #[test]
    fn clear_tx_preserves_other_waiters() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 0);
        g.register(tx(2), 0);
        g.record_wait(tx(1), 99, &key(b"k"), 0);
        g.record_wait(tx(2), 99, &key(b"k"), 0);
        g.clear_tx(tx(1));
        // tx 2 still waits on 99.
        assert_eq!(g.edge_count(), 1);
    }

    #[test]
    fn snapshot_is_stable_after_mutation() {
        // A captured snapshot must not reflect later mutations - the
        // orchestrator already holds its own copy and the shard is
        // free to keep going.
        let g = LocalWaitGraph::new();
        g.record_wait(tx(1), 2, &key(b"k"), 0);
        let snap = g.snapshot();
        g.record_wait(tx(3), 4, &key(b"k2"), 0);
        assert_eq!(snap.edges.len(), 1);
        assert_eq!(g.snapshot().edges.len(), 2);
    }

    #[test]
    fn poison_flags_victim_until_cleared() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 0);
        assert!(!g.is_poisoned(tx(1)));
        g.poison(tx(1));
        assert!(g.is_poisoned(tx(1)));
        assert_eq!(g.poisoned_count(), 1);
        g.clear_tx(tx(1));
        assert!(!g.is_poisoned(tx(1)));
        assert_eq!(g.poisoned_count(), 0);
    }

    #[test]
    fn poison_is_scoped_per_tx() {
        let g = LocalWaitGraph::new();
        g.poison(tx(1));
        assert!(g.is_poisoned(tx(1)));
        assert!(!g.is_poisoned(tx(2)));
    }

    #[test]
    fn is_active_flips_on_register_and_clear() {
        let g = LocalWaitGraph::new();
        assert!(!g.is_active(tx(1)));
        g.register(tx(1), 0);
        assert!(g.is_active(tx(1)));
        g.clear_tx(tx(1));
        assert!(!g.is_active(tx(1)));
    }

    #[test]
    fn reverse_index_cleans_up_when_last_waiter_leaves() {
        // Internal invariant: after every `holder` loses all waiters,
        // the reverse index entry for that holder goes away so long
        // running managers don't leak empty sets.
        let g = LocalWaitGraph::new();
        g.register(tx(1), 0);
        g.record_wait(tx(1), 99, &key(b"k"), 0);
        g.clear_tx(tx(1));
        // Peek into the inner state - only the test crate knows the
        // private field layout, so this is safe.
        let inner = g.inner.lock().unwrap();
        assert!(!inner.reverse.contains_key(&99));
    }

    #[test]
    fn record_wait_with_shard_returns_cross_shard_token_when_holder_is_remote() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 10);
        let out = g.record_wait_with_shard(tx(1), 42, 7, Some(0), &key(b"k"), 100);
        assert_eq!(
            out,
            Some(CrossShardWait {
                waiter: tx(1),
                holder_tx_id: 42,
                holder_shard: 7,
            })
        );
        assert_eq!(g.edge_count(), 1);
    }

    #[test]
    fn record_wait_with_shard_returns_none_for_local_holder() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 10);
        g.register(tx(2), 10);
        let out = g.record_wait_with_shard(tx(1), 2, 0, Some(0), &key(b"k"), 100);
        assert_eq!(out, None);
        assert_eq!(g.edge_count(), 1);
    }

    #[test]
    fn record_wait_with_shard_drops_self_edge() {
        let g = LocalWaitGraph::new();
        let out = g.record_wait_with_shard(tx(5), 5, 7, Some(0), &key(b"k"), 0);
        assert_eq!(out, None);
        assert_eq!(g.edge_count(), 0);
    }

    #[test]
    fn tx_cost_snapshot_returns_live_entry() {
        let g = LocalWaitGraph::new();
        g.register(tx(1), 100);
        g.bump_ops(tx(1), 3);
        let snap = g.tx_cost_snapshot(tx(1)).expect("present");
        assert_eq!(snap.op_count, 3);
        assert_eq!(snap.started_ms, 100);
    }

    #[test]
    fn tx_cost_snapshot_returns_none_for_unknown_tx() {
        let g = LocalWaitGraph::new();
        assert_eq!(g.tx_cost_snapshot(tx(99)), None);
    }
}
