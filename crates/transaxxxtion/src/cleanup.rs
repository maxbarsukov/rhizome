//! TTL-driven cleanup of orphan Percolator locks.
//!
//! Every `CF_LOCK` record carries a `ttl_expires_ms` deadline set by
//! the coordinator at prewrite time. If the coordinator crashes or
//! stalls past the deadline, the lock becomes an orphan - a row that
//! blocks readers even though no live tx is making progress. The
//! cleanup worker walks `CF_LOCK`, pulls out every expired lock, and
//! routes it through [`LockResolver`] so it is either rolled forward
//! (the primary already committed) or rolled back (the primary never
//! reached the decision point). Locks whose primary is on a remote
//! shard surface as `Pending` under a `LocalPrimaryProbe`; they
//! require the network probe to be resolved, so the worker
//! simply leaves them for the next pass.
//!
//! # Threading model
//!
//! The worker is stateless and safe to invoke from any thread. A
//! single [`run_once`](LockCleanupWorker::run_once) call is the smallest
//! unit of work; callers are expected to schedule it periodically
//! (rhizome-node's Tokio runtime owns the ticker -).
//! Concurrent workers on the same engine are safe but wasteful; one
//! worker per engine is the intended deployment.
//!
//! # Consistency note
//!
//! Each lock is resolved in its own atomic batch (inside
//! `LockResolver::resolve`). The worker never touches MVCC state
//! directly - it only hands off expired keys - so there is no window
//! where the engine is observably inconsistent.
//!
//! Provides orphan-lock auto-rollback after TTL and commit-forward
//! for orphaned locks whose primary already committed.

use bedrock::resolver::{LockResolver, PrimaryProbe, ResolveReport};
use bedrock::BedrockEngine;

use crate::error::Result;

/// Tally of actions taken across one cleanup pass. Useful for metrics
/// and tests; intentionally cheap to produce.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CleanupReport {
    /// Total lock rows visited.
    pub scanned: usize,
    /// Of those, how many were past their TTL.
    pub expired: usize,
    /// Expired locks whose primary committed; resolver rolled them
    /// forward.
    pub rolled_forward: usize,
    /// Expired locks that were aborted; resolver rolled them back.
    pub rolled_back: usize,
    /// Expired locks that the resolver could not classify (e.g.
    /// primary on a remote shard under a local-only probe). Left
    /// in place for the next pass.
    pub still_pending: usize,
}

impl CleanupReport {
    /// `true` iff every expired lock was resolved (none left `Pending`).
    #[must_use]
    pub const fn is_clean(&self) -> bool {
        self.still_pending == 0
    }
}

/// Stateless helper that runs a single cleanup pass. The resolver it
/// wraps owns the probe strategy.
pub struct LockCleanupWorker<'a, P: PrimaryProbe> {
    engine: &'a BedrockEngine,
    resolver: LockResolver<'a, P>,
}

impl<'a, P: PrimaryProbe> LockCleanupWorker<'a, P> {
    pub const fn new(engine: &'a BedrockEngine, resolver: LockResolver<'a, P>) -> Self {
        Self { engine, resolver }
    }

    /// Walk `CF_LOCK`, resolve every lock past its TTL. Returns a
    /// tally of what happened. Errors short-circuit the pass so the
    /// caller sees the first failure - the partial work already
    /// applied via the resolver's batches remains committed.
    pub fn run_once(&self, now_ms: u64) -> Result<CleanupReport> {
        self.walk(now_ms, Mode::TtlOnly)
    }

    /// Process **every** lock regardless of TTL. Intended for node
    /// bootstrap: after a crash, locks left behind by the previous
    /// run may still be within their TTL window but their coordinator
    /// is dead. Letting them sit blocks readers for no reason.
    ///
    /// The primary-probe semantics are unchanged: locks whose primary
    /// lives on a remote shard still surface as `Pending` and are
    /// left in place - they are the cross-shard flow's responsibility
    ///.
    pub fn reconcile_all(&self, now_ms: u64) -> Result<CleanupReport> {
        self.walk(now_ms, Mode::All)
    }

    fn walk(&self, now_ms: u64, mode: Mode) -> Result<CleanupReport> {
        let mut report = CleanupReport::default();
        // In bootstrap mode we believe every coordinator that could
        // have owned these locks is gone - hence the classification
        // clock is pinned to `u64::MAX`. A lock with a non-zero TTL
        // will then be treated as expired, letting the resolver reach
        // the Aborted branch when no `CF_WRITE` record exists. Locks
        // with the `ttl=0` sentinel ("never expires") still stay
        // Pending; those are test-only, and in production every lock
        // carries a real TTL.
        let classify_now = match mode {
            Mode::TtlOnly => now_ms,
            Mode::All => u64::MAX,
        };
        for (key, lock) in self.engine.scan_all_locks()? {
            report.scanned += 1;
            let eligible = match mode {
                Mode::TtlOnly => lock.is_expired(now_ms),
                Mode::All => true,
            };
            if !eligible {
                continue;
            }
            if lock.is_expired(now_ms) {
                report.expired += 1;
            }
            match self.resolver.resolve(&key, &lock, classify_now)? {
                ResolveReport::RolledForward(_) => report.rolled_forward += 1,
                ResolveReport::RolledBack => report.rolled_back += 1,
                ResolveReport::Pending => report.still_pending += 1,
            }
        }
        Ok(report)
    }
}

#[derive(Clone, Copy)]
enum Mode {
    /// Only touch locks that have passed their `ttl_expires_ms`.
    TtlOnly,
    /// Reconcile every lock regardless of TTL (bootstrap path).
    All,
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::lock::{vertex_lock_key, LockMeta, LockOp};
    use bedrock::mvcc::get_vertex_at;
    use bedrock::resolver::LocalPrimaryProbe;
    use bedrock::value;
    use bedrock::write_col::{WriteMeta, WriteOp};
    use rhizome_common::hlc::Hlc;
    use rhizome_proto::v1::Vertex;
    use tempfile::TempDir;

    fn open() -> (TempDir, BedrockEngine) {
        let dir = TempDir::new().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        (dir, engine)
    }

    fn vertex(id: u64, t: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: t.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn plant(engine: &BedrockEngine, id: u64, v: &Vertex, start_ts: Hlc, ttl_ms: u64) -> Vec<u8> {
        let lk = vertex_lock_key(id).to_vec();
        let mut b = engine.batch();
        b.buffer_lock_put(
            &lk,
            &LockMeta {
                primary_shard: 0,
                primary_key: lk.clone(),
                start_ts,
                tx_id: id,
                ttl_expires_ms: ttl_ms,
                op: LockOp::Put(value::encode_vertex(v)),
            },
        )
        .unwrap();
        engine.apply(b).unwrap();
        lk
    }

    #[test]
    fn run_once_on_empty_store_reports_nothing() {
        let (_d, e) = open();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let worker = LockCleanupWorker::new(&e, resolver);
        let report = worker.run_once(1_000).unwrap();
        assert_eq!(report, CleanupReport::default());
        assert!(report.is_clean());
    }

    #[test]
    fn unexpired_locks_are_left_alone() {
        let (_d, e) = open();
        let lk = plant(&e, 1, &vertex(1, "pending"), Hlc::new(100, 0), 10_000);
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let worker = LockCleanupWorker::new(&e, resolver);
        let report = worker.run_once(5_000).unwrap();
        assert_eq!(report.scanned, 1);
        assert_eq!(report.expired, 0);
        assert!(e.has_lock(&lk).unwrap());
    }

    #[test]
    fn expired_aborted_lock_is_rolled_back() {
        let (_d, e) = open();
        let lk = plant(&e, 1, &vertex(1, "ghost"), Hlc::new(100, 0), 1_000);
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let worker = LockCleanupWorker::new(&e, resolver);
        let report = worker.run_once(5_000).unwrap();
        assert_eq!(report.scanned, 1);
        assert_eq!(report.expired, 1);
        assert_eq!(report.rolled_back, 1);
        assert_eq!(report.rolled_forward, 0);
        assert!(!e.has_lock(&lk).unwrap());
        assert!(get_vertex_at(&e, 1, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
    }

    #[test]
    fn expired_committed_lock_is_rolled_forward() {
        let (_d, e) = open();
        let start_ts = Hlc::new(100, 0);
        let commit_ts = Hlc::new(150, 0);
        let v = vertex(7, "forward");
        let lk = plant(&e, 7, &v, start_ts, 1_000);
        // Primary CF_WRITE already present -> resolver classifies
        // Committed.
        let mut b = e.batch();
        b.buffer_write_put(
            &lk,
            commit_ts,
            WriteMeta {
                op: WriteOp::Put,
                start_ts,
            },
        )
        .unwrap();
        e.apply(b).unwrap();

        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let worker = LockCleanupWorker::new(&e, resolver);
        let report = worker.run_once(5_000).unwrap();
        assert_eq!(report.expired, 1);
        assert_eq!(report.rolled_forward, 1);
        assert_eq!(report.rolled_back, 0);
        assert!(!e.has_lock(&lk).unwrap());
        assert_eq!(get_vertex_at(&e, 7, Hlc::new(200, 0)).unwrap().unwrap(), v);
    }

    #[test]
    fn cross_shard_expired_lock_stays_pending() {
        let (_d, e) = open();
        // Secondary on shard 0 points at a primary on shard 7 - local
        // probe can't classify -> Pending. Worker leaves it alone.
        let v = vertex(1, "remote");
        let start_ts = Hlc::new(100, 0);
        let lk = vertex_lock_key(1).to_vec();
        let mut b = e.batch();
        b.buffer_lock_put(
            &lk,
            &LockMeta {
                primary_shard: 7,
                primary_key: vertex_lock_key(4321).to_vec(),
                start_ts,
                tx_id: 9,
                ttl_expires_ms: 1_000,
                op: LockOp::Put(value::encode_vertex(&v)),
            },
        )
        .unwrap();
        e.apply(b).unwrap();

        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let worker = LockCleanupWorker::new(&e, resolver);
        let report = worker.run_once(5_000).unwrap();
        assert_eq!(report.expired, 1);
        assert_eq!(report.still_pending, 1);
        assert!(!report.is_clean());
        // Secondary lock preserved for the next pass / network probe.
        assert!(e.has_lock(&lk).unwrap());
    }

    #[test]
    fn reconcile_all_ignores_ttl_and_touches_every_lock() {
        // Node bootstrap scenario: one lock is committed-by-primary
        // (-> roll forward), one has no commit record (-> roll back).
        // Both have TTLs far in the future so run_once would skip
        // them; reconcile_all processes both.
        let (_d, engine) = open();
        let val_fwd = vertex(1, "forward");
        let lk_fwd = plant(&engine, 1, &val_fwd, Hlc::new(10, 0), u64::MAX);
        let mut batch = engine.batch();
        batch
            .buffer_write_put(
                &lk_fwd,
                Hlc::new(20, 0),
                WriteMeta {
                    op: WriteOp::Put,
                    start_ts: Hlc::new(10, 0),
                },
            )
            .unwrap();
        engine.apply(batch).unwrap();

        let lk_back = plant(&engine, 2, &vertex(2, "abort"), Hlc::new(30, 0), u64::MAX);

        let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
        let worker = LockCleanupWorker::new(&engine, resolver);
        // now_ms small enough that nothing is TTL-expired.
        let report = worker.reconcile_all(100).unwrap();
        assert_eq!(report.scanned, 2);
        assert_eq!(report.expired, 0); // none past TTL
        assert_eq!(report.rolled_forward, 1);
        assert_eq!(report.rolled_back, 1);
        assert!(report.is_clean());
        assert!(!engine.has_lock(&lk_fwd).unwrap());
        assert!(!engine.has_lock(&lk_back).unwrap());
        assert_eq!(
            get_vertex_at(&engine, 1, Hlc::new(u64::MAX, u32::MAX))
                .unwrap()
                .unwrap(),
            val_fwd
        );
    }

    #[test]
    fn reconcile_all_preserves_live_cross_shard_locks() {
        // Bootstrap: we crashed, cluster is still running. A secondary
        // lock pointing at a live remote primary must stay in place.
        let (_d, engine) = open();
        let val = vertex(1, "remote");
        let lk = vertex_lock_key(1).to_vec();
        let mut batch = engine.batch();
        batch
            .buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 7,
                    primary_key: vertex_lock_key(9999).to_vec(),
                    start_ts: Hlc::new(50, 0),
                    tx_id: 3,
                    ttl_expires_ms: u64::MAX,
                    op: LockOp::Put(value::encode_vertex(&val)),
                },
            )
            .unwrap();
        engine.apply(batch).unwrap();

        let resolver = LockResolver::new(&engine, LocalPrimaryProbe::new(&engine, 0));
        let worker = LockCleanupWorker::new(&engine, resolver);
        let report = worker.reconcile_all(1_000).unwrap();
        assert_eq!(report.scanned, 1);
        assert_eq!(report.still_pending, 1);
        assert!(!report.is_clean());
        assert!(engine.has_lock(&lk).unwrap());
    }

    #[test]
    fn mixed_batch_is_resolved_per_lock() {
        // One expired-aborted, one expired-committed, one unexpired.
        let (_d, e) = open();
        let lk_ab = plant(&e, 1, &vertex(1, "abort"), Hlc::new(10, 0), 1_000);

        let v_fwd = vertex(2, "forward");
        let lk_fwd = plant(&e, 2, &v_fwd, Hlc::new(20, 0), 1_000);
        let mut b = e.batch();
        b.buffer_write_put(
            &lk_fwd,
            Hlc::new(30, 0),
            WriteMeta {
                op: WriteOp::Put,
                start_ts: Hlc::new(20, 0),
            },
        )
        .unwrap();
        e.apply(b).unwrap();

        let lk_live = plant(&e, 3, &vertex(3, "live"), Hlc::new(30, 0), 10_000);

        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let worker = LockCleanupWorker::new(&e, resolver);
        let report = worker.run_once(5_000).unwrap();
        assert_eq!(report.scanned, 3);
        assert_eq!(report.expired, 2);
        assert_eq!(report.rolled_back, 1);
        assert_eq!(report.rolled_forward, 1);
        assert!(report.is_clean());
        assert!(!e.has_lock(&lk_ab).unwrap());
        assert!(!e.has_lock(&lk_fwd).unwrap());
        assert!(e.has_lock(&lk_live).unwrap());
    }
}
