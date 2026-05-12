//! `TxManager`: per-shard entry point for starting and finishing transactions.
//!
//! Owns one `HlcClock` and one monotonic `TxId` counter behind a `Mutex`. Every
//! `begin` ticks the clock and hands out a fresh `Transaction` with a snapshot
//! timestamp; every `commit` ticks again and flushes buffered writes at the
//! new `commit_ts`.
//!
//! ## Timestamp discipline
//!
//! Local HLC; external consistency is obtained by pairing it with a
//! [`TrueTime`] oracle and executing `commit-wait >= 2*epsilon` between
//! durability and the client ACK (ADR-002). The oracle is optional - without
//! it the manager provides Snapshot Isolation on a single shard but no
//! cross-shard external consistency. Production binaries always wire a real
//! oracle; tests routinely opt out.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use bedrock::BedrockEngine;
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_common::time::TrueTime;

use crate::deadlock::{CrossShardWaitSink, LocalWaitGraph, LockProbeOutcomeSink};
use crate::error::{Result, TxError};
use crate::ssi::{CommitDecision, ConflictGraph, IsolationLevel};
use crate::tx::{Transaction, TxId};

/// Single-shard transaction coordinator. Cheap to reference-share
/// (`Arc<TxManager>`); all mutating state is behind a single mutex.
pub struct TxManager {
    engine: BedrockEngine,
    truetime: Option<Arc<dyn TrueTime>>,
    conflict: Arc<ConflictGraph>,
    wait: Arc<LocalWaitGraph>,
    /// Threaded into every `Transaction` so `record_wait_with_shard` can
    /// classify cross-shard holders and fire a CMH probe. Defaults to `0`.
    local_shard: u32,
    /// Cross-shard wait sink set up after `ProbeInitiator::spawn`. `None`
    /// means this shard opted out of the CMH fast-path (the slow-path
    /// orchestrator still closes cycles).
    probe_sink: Option<Arc<dyn CrossShardWaitSink>>,
    /// Read-path lock-probe outcome sink; wired to the
    /// `rhizome_lock_probe_outcomes_total{kind=...}` counter family.
    lock_outcome_sink: Option<Arc<dyn LockProbeOutcomeSink>>,
    inner: Mutex<Inner>,
}

struct Inner {
    next_id: u64,
    clock: HlcClock,
    active: HashSet<TxId>,
}

impl TxManager {
    /// Wall-clock HLC, no `TrueTime` - Snapshot Isolation only (see ADR-002).
    #[must_use]
    pub fn new(engine: BedrockEngine) -> Self {
        Self::with_clock(engine, HlcClock::new())
    }

    /// Caller-supplied clock for deterministic tests.
    #[must_use]
    pub fn with_clock(engine: BedrockEngine, clock: HlcClock) -> Self {
        Self {
            engine,
            truetime: None,
            conflict: Arc::new(ConflictGraph::new()),
            wait: Arc::new(LocalWaitGraph::new()),
            local_shard: 0,
            probe_sink: None,
            lock_outcome_sink: None,
            inner: Mutex::new(Inner {
                next_id: 0,
                clock,
                active: HashSet::new(),
            }),
        }
    }

    /// HLC + `TrueTime` oracle. Each `commit` waits out
    /// `now().earliest > commit_ts.physical` for external consistency.
    #[must_use]
    pub fn with_clock_and_truetime(
        engine: BedrockEngine,
        clock: HlcClock,
        truetime: Arc<dyn TrueTime>,
    ) -> Self {
        Self {
            engine,
            truetime: Some(truetime),
            conflict: Arc::new(ConflictGraph::new()),
            wait: Arc::new(LocalWaitGraph::new()),
            local_shard: 0,
            probe_sink: None,
            lock_outcome_sink: None,
            inner: Mutex::new(Inner {
                next_id: 0,
                clock,
                active: HashSet::new(),
            }),
        }
    }

    /// Builder: attach a [`CrossShardWaitSink`] and set the manager's
    /// shard identity. Every [`Transaction`] handed out after this call
    /// inherits both - cross-shard `Pending`-lock waits flow into the
    /// sink (typically `rhizome_node::ProbeInitiator`) so the CMH
    /// fast-path can fire probes.
    ///
    /// `new` / `with_clock` / `with_clock_and_truetime` default to
    /// `local_shard = 0` and no sink, which is what every in-crate
    /// unit test wants. Production wiring always calls this builder.
    #[must_use]
    pub fn with_probe_sink(mut self, local_shard: u32, sink: Arc<dyn CrossShardWaitSink>) -> Self {
        self.local_shard = local_shard;
        self.probe_sink = Some(sink);
        self
    }

    /// Attach a sink so every transaction's read-path lock probe increments
    /// exactly one `rhizome_lock_probe_outcomes_total{kind=...}` counter.
    #[must_use]
    pub fn with_lock_outcome_sink(mut self, sink: Arc<dyn LockProbeOutcomeSink>) -> Self {
        self.lock_outcome_sink = Some(sink);
        self
    }

    /// Best-effort shard locator for `tx_id`. **Plan A**: returns `None`
    /// unconditionally - the caller treats the holder as cross-shard and lets
    /// the sink initiate a probe. **Plan B** (ADR-006) wires a real shard
    /// directory; locally-owned ids will return `Some(self.local_shard)` so
    /// the probe call stays local.
    #[must_use]
    #[allow(clippy::unused_self)]
    pub fn locate_shard(&self, _tx_id: u64) -> Option<u32> {
        None
    }

    #[must_use]
    pub fn local_shard(&self) -> u32 {
        self.local_shard
    }

    /// SSI conflict graph handle (exposed for telemetry; the manager already
    /// threads it through `begin_with_isolation` and `commit`).
    #[must_use]
    pub fn conflict_graph(&self) -> &Arc<ConflictGraph> {
        &self.conflict
    }

    /// Deadlock wait-for graph; the node-side `DeadlockReporter` polls via
    /// `LocalWaitGraph::snapshot` and `DeadlockService.Abort` feeds poisons back.
    #[must_use]
    pub fn wait_graph(&self) -> &Arc<LocalWaitGraph> {
        &self.wait
    }

    /// Default `Snapshot` isolation.
    pub fn begin(&self) -> Transaction {
        self.begin_with_isolation(IsolationLevel::Snapshot)
    }

    /// Under `Serializable`, the conflict graph is attached and a slot is
    /// registered so subsequent reads/writes feed the rw-edge detector.
    pub fn begin_with_isolation(&self, level: IsolationLevel) -> Transaction {
        let (id, start_ts) = {
            let mut inner = self.inner.lock().expect("tx manager mutex poisoned");
            let id = TxId(inner.next_id);
            inner.next_id += 1;
            let start_ts = inner.clock.tick();
            inner.active.insert(id);
            (id, start_ts)
        };
        let graph = if level == IsolationLevel::Serializable {
            // Sample the TrueTime interval at begin time so the SSI predicate
            // can drop provably-before-X neighbours. Without an oracle the
            // graph falls back to HLC-overlap via the zero-width helper.
            if let Some(tt) = &self.truetime {
                self.conflict
                    .register_begin_with_interval(id, start_ts, tt.now());
            } else {
                self.conflict.register_begin(id, start_ts);
            }
            Some(Arc::clone(&self.conflict))
        } else {
            None
        };
        self.wait.register(id, now_unix_ms());
        let mut tx = Transaction::begin_with_probe(
            id,
            start_ts,
            level,
            graph,
            Some(Arc::clone(&self.wait)),
            self.local_shard,
            self.probe_sink.clone(),
        );
        if let Some(sink) = self.lock_outcome_sink.clone() {
            tx = tx.with_lock_outcome_sink(sink);
        }
        tx
    }

    /// Tx pinned to an explicit `start_ts` - used by cursor pagination, where
    /// page 1 stores `tx.start_ts()` in the cursor and later pages reopen at
    /// the same snapshot. The manager's clock does not regress: a later commit
    /// from this tx still picks a fresh `commit_ts` via `clock.tick()`.
    /// Pinning does not block MVCC GC, so a cursor whose snapshot falls
    /// outside the retention window reads the first post-pruning version.
    pub fn begin_at(&self, start_ts: Hlc) -> Transaction {
        let id = {
            let mut inner = self.inner.lock().expect("tx manager mutex poisoned");
            let id = TxId(inner.next_id);
            inner.next_id += 1;
            inner.active.insert(id);
            id
        };
        self.wait.register(id, now_unix_ms());
        let mut tx = Transaction::begin_with_probe(
            id,
            start_ts,
            IsolationLevel::Snapshot,
            None,
            Some(Arc::clone(&self.wait)),
            self.local_shard,
            self.probe_sink.clone(),
        );
        if let Some(sink) = self.lock_outcome_sink.clone() {
            tx = tx.with_lock_outcome_sink(sink);
        }
        tx
    }

    /// Pick `commit_ts` by ticking the clock and flush buffered writes at
    /// that ts. With a `TrueTime` oracle the call then blocks until
    /// `now().earliest > commit_ts.physical` (commit-wait for external
    /// consistency); without one, the manager returns as soon as durability
    /// completes (SI only). The active-set entry is removed either way;
    /// commit-wait runs only on success - a failed commit exposed no write
    /// to linearize against.
    pub fn commit(&self, mut tx: Transaction) -> Result<Hlc> {
        let commit_ts = self.prepare_commit(&mut tx)?;
        self.commit_after_prepare(tx, commit_ts)
    }

    /// Engine-direct commit; used when no raft handle is configured. The
    /// raft-bridged production path replaces it with
    /// `drain_writes_into_ops` -> `propose` -> `finalize_commit`.
    pub fn commit_after_prepare(&self, tx: Transaction, commit_ts: Hlc) -> Result<Hlc> {
        let id = tx.id();
        let is_serializable = tx.isolation() == IsolationLevel::Serializable;
        let result = tx.commit(&self.engine, commit_ts);
        self.bookkeeping_after_apply(id, is_serializable, &result);
        if result.is_ok() {
            if let Some(tt) = &self.truetime {
                tt.wait_until_past(commit_ts.physical);
            }
        }
        result
    }

    /// first half of an externally-driven commit (the
    /// other half is `finalize_commit`). Performs poison-check,
    /// SSI pivot validation and ticks the manager's clock to take
    /// `commit_ts`. **Does not flush writes** - the caller is
    /// expected to ship the buffered writes through whatever path
    /// they need (raft propose, direct engine apply, ...) and then
    /// call `finalize_commit` / `cancel_commit` depending on
    /// the outcome.
    ///
    /// Failure modes mirror the inline checks in `commit`: poison
    /// -> `VictimOfDeadlock`, SSI dangerous structure ->
    /// `SerializationFailure`, `start_ts > commit_ts` ->
    /// `InvalidState`. On any of these, the manager has already
    /// rolled back its bookkeeping - caller must not invoke
    /// `finalize_commit`/`cancel_commit`.
    pub fn prepare_commit(&self, tx: &mut Transaction) -> Result<Hlc> {
        // do NOT call `tx.ensure_active()` at entry. That
        // helper itself surfaces a poisoned tx as `VictimOfDeadlock`
        // (no cleanup), which would skip the bookkeeping that the
        // poison-path below performs. We reach the poison-check
        // first, then a basic state guard, then SSI / tick.
        let id = tx.id();
        let is_serializable = tx.isolation() == IsolationLevel::Serializable;

        // Basic state guard - prevent double-commit / commit-after-abort.
        // Same shape as `Transaction::ensure_active` but without the
        // poison branch (we handle that next).
        if !tx.is_active() {
            return Err(TxError::InvalidState(format!("tx {id:?} is not Active")));
        }

        // Poisoned by the cross-shard deadlock detector. Cleanup matches a normal
        // abort - caller should NOT call `cancel_commit` on top of this.
        if self.wait.is_poisoned(id) {
            self.wait.clear_tx(id);
            if is_serializable {
                self.conflict.mark_aborted(id);
            }
            self.inner
                .lock()
                .expect("tx manager mutex poisoned")
                .active
                .remove(&id);
            return Err(TxError::VictimOfDeadlock(id.0));
        }

        // Pivot check runs BEFORE the commit_ts tick - serialization failures
        // never burn an HLC tick (the old order leaked timestamps on every abort).
        if is_serializable {
            if let CommitDecision::Abort { reason } = self.conflict.validate_commit(id) {
                self.conflict.mark_aborted(id);
                self.wait.clear_tx(id);
                self.inner
                    .lock()
                    .expect("tx manager mutex poisoned")
                    .active
                    .remove(&id);
                return Err(TxError::SerializationFailure(reason));
            }
        }

        let commit_ts = {
            let mut inner = self.inner.lock().expect("tx manager mutex poisoned");
            inner.clock.tick()
        };
        if commit_ts < tx.start_ts() {
            // Defensive: tests can inject a clock source that goes backward.
            return Err(TxError::InvalidState(format!(
                "commit_ts {commit_ts:?} precedes start_ts {:?}",
                tx.start_ts()
            )));
        }
        Ok(commit_ts)
    }

    /// Second half of the raft-bridged commit. The caller already flushed
    /// writes via `raft.propose`, so this only runs bookkeeping and the
    /// `TrueTime` commit-wait. Returns `commit_ts` after the wait completes.
    pub fn finalize_commit(&self, mut tx: Transaction, commit_ts: Hlc) -> Result<Hlc> {
        let id = tx.id();
        let is_serializable = tx.isolation() == IsolationLevel::Serializable;
        tx.mark_committed(commit_ts)?;
        self.bookkeeping_after_apply(id, is_serializable, &Ok(commit_ts));
        if let Some(tt) = &self.truetime {
            tt.wait_until_past(commit_ts.physical);
        }
        Ok(commit_ts)
    }

    /// Rollback after a successful `prepare_commit` but a failed external
    /// write phase (e.g. raft rejected the entry). Drops buffered writes,
    /// marks the tx aborted in SSI bookkeeping, clears the wait-graph entry.
    /// The previously-handed-back `commit_ts` is silently discarded.
    pub fn cancel_commit(&self, tx: Transaction) {
        let id = tx.id();
        let is_serializable = tx.isolation() == IsolationLevel::Serializable;
        tx.abort();
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .active
            .remove(&id);
        if is_serializable {
            self.conflict.mark_aborted(id);
        }
        self.wait.clear_tx(id);
    }

    /// Cleanup shared by the engine-direct (`commit`) and raft-bridged
    /// (`finalize_commit`) paths. Commit-wait is deliberately not done here -
    /// the two paths have different return semantics around it.
    fn bookkeeping_after_apply(&self, id: TxId, is_serializable: bool, result: &Result<Hlc>) {
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .active
            .remove(&id);
        if is_serializable {
            match result {
                Ok(ts) => {
                    if let Some(tt) = &self.truetime {
                        // Sample commit interval BEFORE commit-wait so the SSI
                        // graph stores the actual durability window.
                        self.conflict
                            .mark_committed_with_interval(id, *ts, tt.now());
                    } else {
                        self.conflict.mark_committed(id, *ts);
                    }
                }
                Err(_) => self.conflict.mark_aborted(id),
            }
        }
        self.wait.clear_tx(id);
    }

    /// Drops buffered writes and removes the active-set entry. Never fails.
    pub fn abort(&self, tx: Transaction) {
        let id = tx.id();
        let is_serializable = tx.isolation() == IsolationLevel::Serializable;
        tx.abort();
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .active
            .remove(&id);
        if is_serializable {
            self.conflict.mark_aborted(id);
        }
        self.wait.clear_tx(id);
    }

    /// Number of transactions currently in `Active` state. For
    /// observability - not a synchronization primitive.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .active
            .len()
    }

    /// Peek at the HLC without advancing. Intended for tests and
    /// telemetry; do NOT use this as a commit timestamp.
    #[must_use]
    pub fn clock_peek(&self) -> Hlc {
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .clock
            .peek()
    }

    /// Tick the manager's HLC and return the new timestamp. The 2PC
    /// coordinator uses this on the primary shard to allocate a
    /// distributed `commit_ts` - every participant commits at the same
    /// `commit_ts`, and the clock on every other shard absorbs it
    /// through MVCC writes (HLC merge keeps physical-time monotonicity).
    pub fn tick_clock(&self) -> Hlc {
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .clock
            .tick()
    }

    /// HLC merge-then-tick: absorb `msg` into the clock (so the
    /// internal state is at least `msg`) and return the next tick.
    /// Used by the 2PC coordinator on the primary shard to guarantee
    /// the allocated `commit_ts` is strictly greater than every
    /// participant's `start_ts`, regardless of per-shard clock skew.
    pub fn tick_clock_past(&self, msg: Hlc) -> Hlc {
        let mut inner = self.inner.lock().expect("tx manager mutex poisoned");
        inner.clock.update(msg);
        inner.clock.tick()
    }

    /// Direct handle to the shard's storage engine. Used by the 2PC
    /// coordinator to buffer per-shard batches that mix MVCC,
    /// `CF_WRITE`, and `CF_LOCK` operations in a single atomic write.
    #[must_use]
    pub fn engine(&self) -> &BedrockEngine {
        &self.engine
    }

    /// Transition `tx` to `Committed` at `commit_ts`, drop it from the
    /// active set, and run commit-wait if a [`TrueTime`] oracle is
    /// attached. Called by the 2PC coordinator after the per-shard
    /// commit batch (MVCC + `CF_WRITE` + `CF_LOCK` remove) has been
    /// durably applied - the coordinator has already done the work, so
    /// this method only updates the registry and clock-wait bookkeeping.
    pub fn finalize_committed(&self, mut tx: Transaction, commit_ts: Hlc) -> Result<Hlc> {
        let id = tx.id();
        let is_serializable = tx.isolation() == IsolationLevel::Serializable;
        tx.mark_committed(commit_ts)?;
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .active
            .remove(&id);
        if is_serializable {
            if let Some(tt) = &self.truetime {
                // See `commit` for why we sample before `wait_until_past`.
                self.conflict
                    .mark_committed_with_interval(id, commit_ts, tt.now());
            } else {
                self.conflict.mark_committed(id, commit_ts);
            }
        }
        self.wait.clear_tx(id);
        if let Some(tt) = &self.truetime {
            tt.wait_until_past(commit_ts.physical);
        }
        Ok(commit_ts)
    }

    /// Transition `tx` to `Aborted` and drop it from the active set.
    /// Counterpart to [`finalize_committed`](Self::finalize_committed)
    /// on the 2PC rollback path. Never fails.
    pub fn finalize_aborted(&self, mut tx: Transaction) {
        let id = tx.id();
        let is_serializable = tx.isolation() == IsolationLevel::Serializable;
        tx.mark_aborted();
        self.inner
            .lock()
            .expect("tx manager mutex poisoned")
            .active
            .remove(&id);
        if is_serializable {
            self.conflict.mark_aborted(id);
        }
        self.wait.clear_tx(id);
    }
}

/// Wall-clock milliseconds since the Unix epoch. The [`LocalWaitGraph`]
/// uses this as the per-tx `started_ms` input for victim-selection
/// age bookkeeping. If the system clock is somehow before 1970 we fall
/// back to 0, which just makes the tx look infinitely old - the
/// detector's heuristic degrades gracefully.
fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::mvcc::get_vertex_at;
    use bedrock::LockResolver;
    use rhizome_proto::v1::Vertex;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    fn vertex(id: u64, t: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: t.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn open() -> (tempfile::TempDir, BedrockEngine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        (dir, engine)
    }

    // Deterministic clock source for assertion-friendly timestamps.
    static T: AtomicU64 = AtomicU64::new(1000);
    fn ticker() -> u64 {
        // Advance by 10ms on every read so begin/commit produce
        // monotonically distinct timestamps without relying on the
        // HLC logical counter.
        T.fetch_add(10, Ordering::Relaxed)
    }

    #[test]
    fn begin_issues_monotonic_ids_and_tracks_active() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine, HlcClock::with_source(ticker));

        let t1 = mgr.begin();
        let t2 = mgr.begin();
        let t3 = mgr.begin();
        assert_eq!(t1.id(), TxId(0));
        assert_eq!(t2.id(), TxId(1));
        assert_eq!(t3.id(), TxId(2));
        assert_eq!(mgr.active_count(), 3);

        assert!(t1.start_ts() < t2.start_ts());
        assert!(t2.start_ts() < t3.start_ts());
    }

    #[test]
    fn begin_at_pins_snapshot_and_does_not_advance_clock() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        // Seed a vertex so we can read it back at a pinned snapshot.
        let mut t0 = mgr.begin();
        t0.put_vertex(vertex(42, "alpha")).unwrap();
        let commit_ts = mgr.commit(t0).unwrap();

        // Capture the clock and reopen a tx pinned to `commit_ts + 1
        // logical tick` - it must read our seed vertex regardless of
        // however many transactions have started since.
        let before_peek = mgr.clock_peek();
        let pinned = Hlc::new(commit_ts.physical, commit_ts.logical.saturating_add(1));
        let t_pinned = mgr.begin_at(pinned);
        assert_eq!(t_pinned.start_ts(), pinned);

        // Manager clock must not have advanced beyond whatever a
        // contemporaneous `begin()` would produce - `begin_at` is
        // read-only on the clock.
        assert!(mgr.clock_peek() >= before_peek);

        let seen = get_vertex_at(&engine, 42, t_pinned.start_ts())
            .unwrap()
            .unwrap();
        assert_eq!(seen, vertex(42, "alpha"));

        // The pinned tx is tracked just like any other.
        assert_eq!(mgr.active_count(), 1);
        mgr.abort(t_pinned);
        assert_eq!(mgr.active_count(), 0);
    }

    #[test]
    fn commit_round_trips_via_manager_clock() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut t1 = mgr.begin();
        t1.put_vertex(vertex(100, "A")).unwrap();
        let commit_ts = mgr.commit(t1).unwrap();
        assert_eq!(mgr.active_count(), 0);

        // A later reader-snapshot (commit_ts + some logical room) sees the write.
        let t2 = mgr.begin();
        assert!(t2.start_ts() > commit_ts);
        let seen = get_vertex_at(&engine, 100, t2.start_ts()).unwrap().unwrap();
        assert_eq!(seen, vertex(100, "A"));
        mgr.abort(t2);
    }

    #[test]
    fn abort_drops_from_active_set_and_leaves_no_trace() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut t = mgr.begin();
        t.put_vertex(vertex(7, "ghost")).unwrap();
        mgr.abort(t);
        assert_eq!(mgr.active_count(), 0);

        // No version of id=7 exists at any ts.
        assert!(get_vertex_at(&engine, 7, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
    }

    #[test]
    fn concurrent_begin_assigns_distinct_ids() {
        let (_d, engine) = open();
        let mgr = Arc::new(TxManager::with_clock(engine, HlcClock::with_source(ticker)));

        let mut handles = Vec::new();
        for _ in 0..16 {
            let m = Arc::clone(&mgr);
            handles.push(std::thread::spawn(move || m.begin().id()));
        }
        let mut ids: Vec<TxId> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        ids.sort_by_key(|t| t.0);
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(
                usize::try_from(id.0).unwrap(),
                i,
                "ids must be dense and monotonic"
            );
        }
        assert_eq!(mgr.active_count(), 16);
    }

    #[test]
    fn commit_ts_strictly_follows_start_ts() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine, HlcClock::with_source(ticker));

        for _ in 0..8 {
            let tx = mgr.begin();
            let start_ts = tx.start_ts();
            let commit_ts = mgr.commit(tx).unwrap();
            assert!(
                commit_ts > start_ts,
                "commit_ts {commit_ts:?} must be after start_ts {start_ts:?}"
            );
        }
    }

    #[test]
    fn commit_wait_advances_truetime_past_commit_ts() {
        use rhizome_common::time::{MockTrueTime, TrueTime};

        let (_d, engine) = open();
        // Drive HLC with our deterministic `ticker` source; attach a
        // `MockTrueTime` pinned to 100 ms with epsilon = 5 ms and a 20 ms
        // auto-advance per `now()` so the commit-wait loop finishes
        // in microseconds instead of real sleeps.
        let tt = Arc::new(MockTrueTime::new(100, 5));
        tt.set_auto_advance(20);
        let mgr = TxManager::with_clock_and_truetime(
            engine,
            HlcClock::with_source(ticker),
            tt.clone() as Arc<dyn TrueTime>,
        );

        let tx = mgr.begin();
        let commit_ts = mgr.commit(tx).unwrap();

        // After commit-wait returns, MockTrueTime.now().earliest must
        // strictly exceed commit_ts.physical - that IS the external
        // consistency guarantee.
        let interval_after = tt.now();
        assert!(
            interval_after.earliest > commit_ts.physical,
            "mock now().earliest ({}) must be past commit_ts.physical ({}) after wait",
            interval_after.earliest,
            commit_ts.physical,
        );
    }

    // ---------- SSI integration through the full manager path ------

    #[test]
    fn snapshot_default_tx_does_not_touch_conflict_graph() {
        // Sanity: a default SI tx must not register a slot (otherwise
        // we'd leak memory on every begin for callers that never ask
        // for Serializable).
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine, HlcClock::with_source(ticker));
        let t = mgr.begin();
        assert_eq!(t.isolation(), IsolationLevel::Snapshot);
        mgr.abort(t);
        assert_eq!(mgr.conflict_graph().slot_count(), 0);
    }

    #[test]
    fn serializable_begin_registers_slot_and_sees_itself() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine, HlcClock::with_source(ticker));
        let t = mgr.begin_with_isolation(IsolationLevel::Serializable);
        assert_eq!(t.isolation(), IsolationLevel::Serializable);
        assert_eq!(mgr.conflict_graph().slot_count(), 1);
        mgr.abort(t);
    }

    #[test]
    fn serializable_write_skew_aborts_at_commit() {
        // End-to-end write-skew through `TxManager::commit`: two
        // Serializable txs read {a,b}, each writes a different key,
        // both are concurrent. The first to call commit cleanly
        // succeeds (no rw-edge in/out yet at that moment... actually
        // there already is), the second must be rejected as a
        // serialization failure. Either way, at least one commit
        // returns `SerializationFailure` - that is the invariant.
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        // Seed a=1, b=1 so both reads succeed (pre-condition).
        let mut t0 = mgr.begin_with_isolation(IsolationLevel::Snapshot);
        t0.put_vertex(vertex(1, "a")).unwrap();
        t0.put_vertex(vertex(2, "b")).unwrap();
        mgr.commit(t0).unwrap();

        // Both SSI txs start concurrently.
        let mut t1 = mgr.begin_with_isolation(IsolationLevel::Serializable);
        let mut t2 = mgr.begin_with_isolation(IsolationLevel::Serializable);

        // Each reads both a and b (SSI read-set captures it).
        t1.get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
            .unwrap();
        t1.get_vertex(&engine, &LockResolver::local(&engine, 0), 2, 0)
            .unwrap();
        t2.get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
            .unwrap();
        t2.get_vertex(&engine, &LockResolver::local(&engine, 0), 2, 0)
            .unwrap();

        // Write-skew: t1 writes a, t2 writes b. Under SI both would
        // commit cleanly - that's the anomaly.
        t1.put_vertex(vertex(1, "a'")).unwrap();
        t2.put_vertex(vertex(2, "b'")).unwrap();

        let r1 = mgr.commit(t1);
        let r2 = mgr.commit(t2);

        // At least one tx must see SerializationFailure.
        let aborted = matches!(r1, Err(TxError::SerializationFailure(_)))
            || matches!(r2, Err(TxError::SerializationFailure(_)));
        assert!(
            aborted,
            "SSI must reject at least one write-skew branch; got r1={r1:?} r2={r2:?}"
        );
    }

    #[test]
    fn serializable_no_conflict_commits_both() {
        // Control case: two SSI txs that touch disjoint keys both
        // commit cleanly - the tracking overhead must not over-abort
        // independent workloads.
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut t1 = mgr.begin_with_isolation(IsolationLevel::Serializable);
        let mut t2 = mgr.begin_with_isolation(IsolationLevel::Serializable);
        t1.put_vertex(vertex(100, "x")).unwrap();
        t2.put_vertex(vertex(200, "y")).unwrap();

        mgr.commit(t1).expect("disjoint t1 must commit");
        mgr.commit(t2).expect("disjoint t2 must commit");
    }

    #[test]
    fn serialization_failure_does_not_flush_writes() {
        // When SSI aborts at commit, the pre-commit buffer must be
        // dropped and **nothing** should land in the MVCC CF -
        // otherwise we'd violate atomicity of a rejected commit.
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        // Seed so both reads have a snapshot.
        let mut t0 = mgr.begin_with_isolation(IsolationLevel::Snapshot);
        t0.put_vertex(vertex(1, "a")).unwrap();
        t0.put_vertex(vertex(2, "b")).unwrap();
        mgr.commit(t0).unwrap();

        let mut t1 = mgr.begin_with_isolation(IsolationLevel::Serializable);
        let mut t2 = mgr.begin_with_isolation(IsolationLevel::Serializable);
        t1.get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
            .unwrap();
        t1.get_vertex(&engine, &LockResolver::local(&engine, 0), 2, 0)
            .unwrap();
        t2.get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
            .unwrap();
        t2.get_vertex(&engine, &LockResolver::local(&engine, 0), 2, 0)
            .unwrap();
        t1.put_vertex(vertex(1, "t1-wrote-a")).unwrap();
        t2.put_vertex(vertex(2, "t2-wrote-b")).unwrap();

        let r1 = mgr.commit(t1);
        let r2 = mgr.commit(t2);

        // Figure out which commit survived - at most one flushes
        // writes, the loser's buffer must be dropped.
        let loser_vertex = if matches!(r1, Err(TxError::SerializationFailure(_))) {
            1
        } else if matches!(r2, Err(TxError::SerializationFailure(_))) {
            2
        } else {
            panic!("expected at least one SSI abort");
        };
        let still_seed = matches!(loser_vertex, 1)
            .then(|| vertex(1, "a"))
            .unwrap_or_else(|| vertex(2, "b"));
        // Read at "now" - manager clock advanced through both commits;
        // the seed is the latest value for the aborted branch.
        let latest = get_vertex_at(&engine, still_seed.id, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .unwrap();
        assert_eq!(
            latest, still_seed,
            "aborted SSI tx must not have flushed writes for id={}",
            still_seed.id
        );
    }

    #[test]
    fn truetime_intervals_threaded_into_ssi_drop_rw_edges_between_sequential_txs() {
        // item 5 wiring check. Two sequential `Serializable` txs
        // touch the same key; commit-wait between them guarantees
        // T2.start_interval.earliest > T1.commit_interval.latest, so
        // the SSI predicate must classify the pair as serial and skip
        // the rw-edge that baseline (HLC-only) would have
        // created when commit_ts and start_ts share a physical tick.
        use rhizome_common::time::{MockTrueTime, TrueTime};

        let (_d, engine) = open();
        // Pick a TrueTime physical-ms (10_000) past the deterministic
        // HLC ticker (starts at 1000) so commit-wait converges quickly
        // - wait_until_past(commit_ts.physical) returns on the first
        // `now()` call.
        let tt = Arc::new(MockTrueTime::new(10_000, 5));
        tt.set_auto_advance(20);
        let mgr = TxManager::with_clock_and_truetime(
            engine.clone(),
            HlcClock::with_source(ticker),
            tt.clone() as Arc<dyn TrueTime>,
        );

        let mut t1 = mgr.begin_with_isolation(IsolationLevel::Serializable);
        t1.put_vertex(vertex(1, "a")).unwrap();
        mgr.commit(t1).expect("t1 commit must succeed");

        let mut t2 = mgr.begin_with_isolation(IsolationLevel::Serializable);
        t2.get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
            .unwrap();
        let counts = mgr
            .conflict_graph()
            .neighbour_counts(t2.id())
            .expect("t2 slot must exist");
        assert_eq!(
            counts,
            (0, 0),
            "TrueTime + commit-wait must drop the rw-edge between sequential SSI txs (got {counts:?})",
        );
        mgr.abort(t2);
    }

    #[test]
    fn commit_without_truetime_returns_immediately() {
        // Sanity: the old no-oracle path still succeeds and does not
        // touch any clock oracle. Regression guard against accidental
        // `expect("truetime")` on the optional field.
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine, HlcClock::with_source(ticker));
        let tx = mgr.begin();
        mgr.commit(tx).unwrap();
        assert_eq!(mgr.active_count(), 0);
    }

    // ---------- Deadlock wait-graph integration ------------

    #[test]
    fn begin_registers_tx_in_wait_graph() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine, HlcClock::with_source(ticker));
        assert_eq!(mgr.wait_graph().tx_count(), 0);
        let t = mgr.begin();
        assert_eq!(mgr.wait_graph().tx_count(), 1);
        mgr.abort(t);
        assert_eq!(mgr.wait_graph().tx_count(), 0);
    }

    #[test]
    fn commit_clears_wait_graph_entry() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine, HlcClock::with_source(ticker));
        let t = mgr.begin();
        mgr.commit(t).unwrap();
        assert_eq!(mgr.wait_graph().tx_count(), 0);
    }

    #[test]
    fn poisoned_tx_fails_operations_with_victim_error() {
        use bedrock::resolver::{LocalPrimaryProbe, LockResolver};
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        let mut tx = mgr.begin();
        // Poison as if orchestrator picked this tx as the victim.
        mgr.wait_graph().poison(tx.id());

        let err = tx
            .get_vertex(&engine, &LockResolver::local(&engine, 0), 1, 0)
            .unwrap_err();
        assert!(matches!(err, TxError::VictimOfDeadlock(_)));
        // Writes also fail fast.
        let err = tx.put_vertex(vertex(42, "x")).unwrap_err();
        assert!(matches!(err, TxError::VictimOfDeadlock(_)));
        // Lock-aware reads too - the entry path goes through
        // ensure_active like every other op.
        let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
        let err = tx.get_vertex(&engine, &resolver, 1, 0).unwrap_err();
        assert!(matches!(err, TxError::VictimOfDeadlock(_)));
    }

    #[test]
    fn committing_poisoned_tx_returns_victim_error() {
        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));
        let mut tx = mgr.begin();
        tx.put_vertex(vertex(1, "will-never-land")).unwrap();
        mgr.wait_graph().poison(tx.id());

        let err = mgr.commit(tx).unwrap_err();
        assert!(matches!(err, TxError::VictimOfDeadlock(_)));
        assert_eq!(mgr.active_count(), 0);
        // Poison must be consumed on the abort path.
        assert_eq!(mgr.wait_graph().poisoned_count(), 0);
        // And the buffered write is gone - atomicity of a rejected commit.
        assert!(
            bedrock::mvcc::get_vertex_at(&engine, 1, Hlc::new(u64::MAX, u32::MAX))
                .unwrap()
                .is_none(),
        );
    }

    #[test]
    fn pending_lock_records_wait_edge() {
        // A reader hits a Pending lock owned by an in-flight tx. The
        // Resolver surfaces WriteConflict, and *before* it does the
        // wait graph must record (reader -> holder, lock_key).
        use bedrock::lock::{vertex_lock_key, LockMeta, LockOp};
        use bedrock::resolver::{LocalPrimaryProbe, LockResolver};

        let (_d, engine) = open();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

        // Plant a Pending lock owned by tx_id = 999 on vertex 7.
        let lk = vertex_lock_key(7);
        let mut b = engine.batch();
        b.buffer_lock_put(
            &lk,
            &LockMeta {
                primary_shard: 0,
                primary_key: lk.to_vec(),
                start_ts: Hlc::new(5, 0),
                tx_id: 999,
                ttl_expires_ms: u64::MAX, // never expires within test
                op: LockOp::Put(Vec::new()),
            },
        )
        .unwrap();
        engine.apply(b).unwrap();

        let mut tx = mgr.begin();
        let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
        let err = tx.get_vertex(&engine, &resolver, 7, 0).unwrap_err();
        assert!(matches!(err, TxError::WriteConflict(_)));

        // The wait-graph snapshot must carry our edge.
        let snap = mgr.wait_graph().snapshot();
        let hit = snap
            .edges
            .iter()
            .any(|e| e.waiter == tx.id() && e.holder_tx_id == 999 && e.lock_key == lk.to_vec());
        assert!(hit, "wait edge must be recorded: got {:?}", snap.edges);
    }
}
