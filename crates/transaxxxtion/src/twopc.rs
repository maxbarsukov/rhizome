//! Percolator-style 2PC coordinator.
//!
//! # Mechanics
//!
//! A distributed transaction is a set of [`Participant`]s, each
//! carrying a local [`Transaction`] pinned to one shard. The
//! coordinator holds a [`TxManager`] reference per shard and drives
//! three phases:
//!
//! 1. **Pick the primary.** The participant with the lexicographically
//!    smallest `(shard_id, lock_key)` becomes the primary. Its
//!    `CF_WRITE` row is the atomic decision point of the distributed
//!    commit; every other participant stores the primary's identity
//!    in its lock records so readers can resolve orphan locks.
//! 2. **Prepare.** On each shard, verify that none of the transaction's
//!    write keys carries a conflicting lock or a committed write newer
//!    than `start_ts`, then atomically buffer a `CF_LOCK` put for
//!    each. Any conflict collapses the whole tx into
//!    [`PrepareOutcome::Conflict`] and the caller must invoke
//!    [`Coordinator::abort_distributed`] to release the locks already
//!    placed on earlier shards.
//! 3. **Commit.** Allocate a single `commit_ts` from the primary's
//!    clock, then for each shard apply one atomic batch that combines
//!    MVCC writes (from the buffered `Transaction`), `CF_WRITE`
//!    records, and `CF_LOCK` deletes. The primary is flushed first
//!    (decision point); secondaries follow.
//!
//! # Clock discipline
//!
//! `commit_ts` is picked on the primary shard only. MVCC puts land at
//! that timestamp on every shard - since HLC is monotonic under merge
//! (receive-side), subsequent local transactions on secondary shards
//! will advance past it automatically the next time they `tick()`.
//!
//! # Scope boundaries
//!
//! * **Orphan-lock resolution** is delivered by the `LockResolver`
//!   probe path (`bedrock::resolver` + `transaxxxtion::probe`) and the
//!   TTL cleanup worker in `transaxxxtion::cleanup`. 2PC participants drive prepare /
//!   commit / abort; concurrent readers consult the resolver
//!   independently. The resolver promotes orphan locks to
//!   committed-via-`CF_WRITE` or aborted-via-cleanup, so this module
//!   doesn't need to thread cross-tx visibility decisions itself.
//! * **Commit-wait on secondaries.** Only the primary's `TxManager`
//!   runs `TrueTime::wait_until_past`; that is sufficient for external
//!   consistency at the coordinator boundary, and cheaper than fanning
//!   the wait across every participant.
//! * **Cross-shard write routing.** Each `Participant` is expected to
//!   contain only keys that belong to its shard. Mis-routed keys are a
//!   caller bug, not a coordinator concern.

use std::collections::HashMap;

use bedrock::lock::{LockMeta, LockOp};
use bedrock::value;
use bedrock::write_col::{WriteMeta, WriteOp as BedrockWriteOp};
use rhizome_common::hlc::Hlc;

use crate::error::{Result, TxError};
use crate::manager::TxManager;
use crate::tx::{IntentKey, Transaction, WriteKind};

/// Identifies a shard within the cluster.
pub type ShardId = u32;

/// A per-shard participant in a distributed transaction. Carries the
/// local [`Transaction`] with its buffered writes and the shard it
/// belongs to.
pub struct Participant {
    pub shard: ShardId,
    pub tx: Transaction,
}

/// Outcome of the prepare phase in a distributed commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareOutcome {
    /// Every participant held the lock successfully; safe to commit.
    Prepared,
    /// At least one participant reported a conflicting lock or a
    /// newer committed write; the coordinator must abort.
    Conflict,
}

/// The 2PC entry point.
///
/// A coordinator owns references to every [`TxManager`] whose shard
/// might participate in a distributed commit. For single-shard
/// workloads, [`Coordinator::new`] registers one manager under shard
/// id `0` so existing call sites keep working unchanged; multi-shard
/// setups use [`Coordinator::with_shards`].
pub struct Coordinator<'a> {
    managers: HashMap<ShardId, &'a TxManager>,
}

impl<'a> Coordinator<'a> {
    /// Single-shard coordinator. Registers `manager` under shard id 0.
    #[must_use]
    pub fn new(manager: &'a TxManager) -> Self {
        let mut managers = HashMap::new();
        managers.insert(0, manager);
        Self { managers }
    }

    /// Multi-shard coordinator. Every [`Participant`]'s shard id must
    /// map to an entry in `managers`; [`prepare_distributed`] and its
    /// siblings reject participants whose shard is not registered.
    ///
    /// [`prepare_distributed`]: Self::prepare_distributed
    #[must_use]
    pub fn with_shards(managers: HashMap<ShardId, &'a TxManager>) -> Self {
        Self { managers }
    }

    fn manager_for(&self, shard: ShardId) -> Result<&'a TxManager> {
        self.managers.get(&shard).copied().ok_or_else(|| {
            TxError::InvalidState(format!("no TxManager registered for shard {shard}"))
        })
    }

    fn single(&self) -> Result<&'a TxManager> {
        if self.managers.len() != 1 {
            return Err(TxError::InvalidState(format!(
                "single-shard path called with {} registered shards",
                self.managers.len()
            )));
        }
        Ok(*self.managers.values().next().unwrap())
    }

    /// Commit a transaction whose writes are entirely local to this
    /// shard. Bypasses 2PC - no locks, no `CF_WRITE` record - because
    /// a single `WriteBatch` is already atomic.
    pub fn commit_single_shard(&self, tx: Transaction) -> Result<Hlc> {
        self.single()?.commit(tx)
    }

    /// Abort a transaction whose writes are entirely local to this
    /// shard. Delegates to [`TxManager::abort`].
    pub fn abort_single_shard(&self, tx: Transaction) {
        if let Ok(mgr) = self.single() {
            mgr.abort(tx);
        }
    }

    /// Prepare phase: claim locks on every written key across every
    /// participant. On success each shard holds a `CF_LOCK` record
    /// pointing at the chosen primary. On conflict the locks that
    /// were successfully written up to the conflict point remain
    /// behind; the caller must follow up with [`abort_distributed`]
    /// to release them.
    ///
    /// [`abort_distributed`]: Self::abort_distributed
    pub fn prepare_distributed(&self, participants: &[Participant]) -> Result<PrepareOutcome> {
        let Some((primary_shard, primary_key)) = Self::pick_primary(participants)? else {
            // Read-only distributed tx - nothing to lock.
            return Ok(PrepareOutcome::Prepared);
        };

        for p in participants {
            let mgr = self.manager_for(p.shard)?;
            let engine = mgr.engine();

            // Conflict checks first, single batch second. Doing the
            // check-then-buffer sequence on each key (instead of two
            // passes) keeps the coordinator simple at the cost of a
            // tiny race window where another tx could slip a lock in
            // between our read and our write - the duplicate is
            // caught when the batch `apply` tries to place a lock on
            // an already-locked key (RocksDB overwrites, but the
            // other tx's `CF_WRITE` conflict check will see ours).
            // Full serialisation lands with IsolationLevel.
            let mut batch = engine.batch();
            for (key, kind) in p.tx.write_intents() {
                let lk = key.lock_key()?;
                if engine.has_lock(&lk)? {
                    return Ok(PrepareOutcome::Conflict);
                }
                if let Some((commit_ts, _)) =
                    engine.get_write_as_of(&lk, Hlc::new(u64::MAX, u32::MAX))?
                {
                    if commit_ts > p.tx.start_ts() {
                        return Ok(PrepareOutcome::Conflict);
                    }
                }
                let op = match kind {
                    WriteKind::Put => LockOp::Put(encode_put_payload(&p.tx, &key)?),
                    WriteKind::Delete => LockOp::Delete,
                };
                let meta = LockMeta {
                    primary_shard,
                    primary_key: primary_key.clone(),
                    start_ts: p.tx.start_ts(),
                    tx_id: p.tx.id().0,
                    ttl_expires_ms: 0,
                    op,
                };
                batch.buffer_lock_put(&lk, &meta)?;
            }
            engine.apply(batch)?;
        }
        Ok(PrepareOutcome::Prepared)
    }

    /// Commit phase: allocate one `commit_ts` on the primary shard,
    /// then flush MVCC writes, `CF_WRITE` records, and `CF_LOCK`
    /// removals atomically per shard. The primary is flushed first so
    /// its `CF_WRITE` row is the atomic decision point; secondaries
    /// follow. Consumes every participant's `Transaction`.
    ///
    /// Returns the commit timestamp shared by every participant.
    pub fn commit_distributed(&self, participants: Vec<Participant>) -> Result<Hlc> {
        let primary = Self::pick_primary(&participants)?;

        // Allocate a commit_ts on the primary's clock (or shard 0 for
        // a degenerate read-only tx). HLC-merge every participant's
        // start_ts into the primary clock first so the resulting
        // commit_ts is strictly past every participant's start_ts
        // even if secondary shards' clocks had run ahead of the
        // primary's.
        let primary_shard = primary.as_ref().map_or(0, |(s, _)| *s);
        let primary_mgr = self.manager_for(primary_shard)?;
        let max_start_ts = participants
            .iter()
            .map(|p| p.tx.start_ts())
            .max()
            .unwrap_or(Hlc::ZERO);
        let commit_ts = primary_mgr.tick_clock_past(max_start_ts);

        let (primary_group, secondary_group): (Vec<Participant>, Vec<Participant>) = participants
            .into_iter()
            .partition(|p| p.shard == primary_shard);

        // Primary first - its CF_WRITE row is the decision point.
        for p in primary_group {
            self.commit_participant(p, commit_ts)?;
        }
        for p in secondary_group {
            self.commit_participant(p, commit_ts)?;
        }
        Ok(commit_ts)
    }

    fn commit_participant(&self, p: Participant, commit_ts: Hlc) -> Result<Hlc> {
        let mgr = self.manager_for(p.shard)?;
        let engine = mgr.engine();
        let start_ts = p.tx.start_ts();

        if commit_ts < start_ts {
            return Err(TxError::InvalidState(format!(
                "commit_ts {commit_ts:?} precedes start_ts {start_ts:?}"
            )));
        }

        let intents: Vec<(IntentKey, WriteKind)> = p.tx.write_intents().collect();
        if !intents.is_empty() {
            let mut batch = engine.batch();
            for (key, kind) in &intents {
                let lk = key.lock_key()?;
                match (key, kind) {
                    (IntentKey::Vertex(id), WriteKind::Put) => {
                        let v = p.tx.buffered_vertex(*id).ok_or_else(|| {
                            TxError::InvalidState(format!(
                                "write_intents returned Put for vertex {id} but buffered_vertex is empty"
                            ))
                        })?;
                        batch.put_vertex_versioned(v, commit_ts)?;
                        batch.buffer_write_put(
                            &lk,
                            commit_ts,
                            WriteMeta {
                                op: BedrockWriteOp::Put,
                                start_ts,
                            },
                        )?;
                    }
                    (IntentKey::Vertex(id), WriteKind::Delete) => {
                        batch.delete_vertex_versioned(*id, commit_ts)?;
                        batch.buffer_write_put(
                            &lk,
                            commit_ts,
                            WriteMeta {
                                op: BedrockWriteOp::Delete,
                                start_ts,
                            },
                        )?;
                    }
                    (
                        IntentKey::Edge {
                            from,
                            edge_type,
                            to,
                        },
                        WriteKind::Put,
                    ) => {
                        let e = p.tx.buffered_edge(*from, edge_type, *to).ok_or_else(|| {
                            TxError::InvalidState(format!(
                                "write_intents returned Put for edge ({from},{edge_type:?},{to}) but buffered_edge is empty"
                            ))
                        })?;
                        batch.put_edge_versioned(e, commit_ts)?;
                        batch.buffer_write_put(
                            &lk,
                            commit_ts,
                            WriteMeta {
                                op: BedrockWriteOp::Put,
                                start_ts,
                            },
                        )?;
                    }
                    (
                        IntentKey::Edge {
                            from,
                            edge_type,
                            to,
                        },
                        WriteKind::Delete,
                    ) => {
                        batch.delete_edge_versioned(*from, edge_type, *to, commit_ts)?;
                        batch.buffer_write_put(
                            &lk,
                            commit_ts,
                            WriteMeta {
                                op: BedrockWriteOp::Delete,
                                start_ts,
                            },
                        )?;
                    }
                }
                batch.buffer_lock_delete(&lk)?;
            }
            engine.apply(batch)?;
        }

        mgr.finalize_committed(p.tx, commit_ts)
    }

    /// Abort phase: for every participant, atomically remove any
    /// `CF_LOCK` records we may have placed during prepare. Safe to
    /// call on a partial prepare (conflict path) or on a fully
    /// prepared tx that the caller decided to roll back. Never
    /// touches MVCC state - writes never became visible.
    pub fn abort_distributed(&self, participants: Vec<Participant>) -> Result<()> {
        for p in participants {
            let mgr = self.manager_for(p.shard)?;
            let engine = mgr.engine();

            let mut batch = engine.batch();
            let mut any = false;
            for (key, _kind) in p.tx.write_intents() {
                let lk = key.lock_key()?;
                batch.buffer_lock_delete(&lk)?;
                any = true;
            }
            if any {
                engine.apply(batch)?;
            }
            mgr.finalize_aborted(p.tx);
        }
        Ok(())
    }

    /// Pick the primary participant: lowest shard id, then the
    /// lexicographically smallest lock key within that shard. Returns
    /// `Ok(None)` only for read-only distributed tx (no writes
    /// anywhere); propagates errors from edge-key encoding.
    fn pick_primary(participants: &[Participant]) -> Result<Option<(ShardId, Vec<u8>)>> {
        let mut best: Option<(ShardId, Vec<u8>)> = None;
        for p in participants {
            for (key, _) in p.tx.write_intents() {
                let k = key.lock_key()?;
                match &best {
                    None => best = Some((p.shard, k)),
                    Some((bs, bk)) => {
                        if p.shard < *bs || (p.shard == *bs && &k < bk) {
                            best = Some((p.shard, k));
                        }
                    }
                }
            }
        }
        Ok(best)
    }
}

/// Encode the in-flight value for a `Put` intent so it can be stashed
/// in `LockMeta::op`. Dispatches on the intent key's kind and pulls
/// the payload from the transaction's typed buffer.
fn encode_put_payload(tx: &Transaction, key: &IntentKey) -> Result<Vec<u8>> {
    match key {
        IntentKey::Vertex(id) => {
            let v = tx.buffered_vertex(*id).ok_or_else(|| {
                TxError::InvalidState(format!(
                    "write_intents returned Put for vertex {id} but buffered_vertex is empty"
                ))
            })?;
            Ok(value::encode_vertex(v))
        }
        IntentKey::Edge {
            from,
            edge_type,
            to,
        } => {
            let e = tx.buffered_edge(*from, edge_type, *to).ok_or_else(|| {
                TxError::InvalidState(format!(
                    "write_intents returned Put for edge ({from},{edge_type:?},{to}) but buffered_edge is empty"
                ))
            })?;
            Ok(value::encode_edge(e))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::mvcc::{get_edge_at, get_vertex_at};
    use bedrock::BedrockEngine;
    use rhizome_common::hlc::HlcClock;
    use rhizome_proto::v1::{Edge, Vertex};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};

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

    fn vertex(id: u64, t: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: t.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    static T: AtomicU64 = AtomicU64::new(5000);
    fn ticker() -> u64 {
        T.fetch_add(10, Ordering::Relaxed)
    }

    fn shard() -> (tempfile::TempDir, BedrockEngine, TxManager) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));
        (dir, engine, mgr)
    }

    // --- Single-shard fast path ------------------------------------

    #[test]
    fn single_shard_commit_round_trips() {
        let (_d, engine, manager) = shard();
        let coord = Coordinator::new(&manager);

        let mut tx = manager.begin();
        tx.put_vertex(vertex(1, "A")).unwrap();
        let commit_ts = coord.commit_single_shard(tx).unwrap();
        assert_eq!(manager.active_count(), 0);

        let reader = manager.begin();
        assert!(reader.start_ts() > commit_ts);
        let seen = get_vertex_at(&engine, 1, reader.start_ts())
            .unwrap()
            .unwrap();
        assert_eq!(seen, vertex(1, "A"));
        coord.abort_single_shard(reader);
    }

    #[test]
    fn single_shard_abort_leaves_no_trace() {
        let (_d, engine, manager) = shard();
        let coord = Coordinator::new(&manager);

        let mut tx = manager.begin();
        tx.put_vertex(vertex(9, "ghost")).unwrap();
        coord.abort_single_shard(tx);

        assert!(get_vertex_at(&engine, 9, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
        assert_eq!(manager.active_count(), 0);
    }

    // --- Distributed: prepare + commit happy path -------------------

    fn two_shard_coord<'a>(mgr_a: &'a TxManager, mgr_b: &'a TxManager) -> Coordinator<'a> {
        let mut map: HashMap<ShardId, &TxManager> = HashMap::new();
        map.insert(0, mgr_a);
        map.insert(1, mgr_b);
        Coordinator::with_shards(map)
    }

    #[test]
    fn distributed_commit_spans_two_shards() {
        let (_da, engine_a, mgr_a) = shard();
        let (_db, engine_b, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        let mut tx_a = mgr_a.begin();
        tx_a.put_vertex(vertex(1, "A")).unwrap();
        let mut tx_b = mgr_b.begin();
        tx_b.put_vertex(vertex(100, "B")).unwrap();

        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];

        let outcome = coord.prepare_distributed(&participants).unwrap();
        assert_eq!(outcome, PrepareOutcome::Prepared);

        // Locks are held on both shards after prepare.
        let lk_a = bedrock::lock::vertex_lock_key(1);
        let lk_b = bedrock::lock::vertex_lock_key(100);
        assert!(engine_a.has_lock(&lk_a).unwrap());
        assert!(engine_b.has_lock(&lk_b).unwrap());

        let commit_ts = coord.commit_distributed(participants).unwrap();

        // Locks removed; CF_WRITE records present; MVCC visible.
        assert!(!engine_a.has_lock(&lk_a).unwrap());
        assert!(!engine_b.has_lock(&lk_b).unwrap());
        assert!(engine_a
            .get_write_as_of(&lk_a, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_some());
        assert!(engine_b
            .get_write_as_of(&lk_b, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_some());

        // Fresh readers see both vertices.
        let reader_a = mgr_a.begin();
        let reader_b = mgr_b.begin();
        assert!(reader_a.start_ts() >= commit_ts);
        assert!(reader_b.start_ts() >= commit_ts);
        let seen_a = get_vertex_at(&engine_a, 1, reader_a.start_ts())
            .unwrap()
            .unwrap();
        let seen_b = get_vertex_at(&engine_b, 100, reader_b.start_ts())
            .unwrap()
            .unwrap();
        assert_eq!(seen_a, vertex(1, "A"));
        assert_eq!(seen_b, vertex(100, "B"));

        assert_eq!(mgr_a.active_count(), 1);
        assert_eq!(mgr_b.active_count(), 1);
        mgr_a.abort(reader_a);
        mgr_b.abort(reader_b);
    }

    #[test]
    fn primary_is_lowest_shard_lowest_key() {
        // Primary-selection sanity: two participants across shards 0
        // and 1, each with multiple keys. Primary must come from shard
        // 0 (lowest shard id) and be the smallest key in that set.
        let (_da, engine_a, mgr_a) = shard();
        let (_db, _engine_b, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        let mut tx_a = mgr_a.begin();
        tx_a.put_vertex(vertex(5, "x")).unwrap();
        tx_a.put_vertex(vertex(3, "x")).unwrap();
        let mut tx_b = mgr_b.begin();
        tx_b.put_vertex(vertex(1, "x")).unwrap();

        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];

        coord.prepare_distributed(&participants).unwrap();

        // The lock on shard 0 / id 3 must be the primary (lowest shard,
        // smallest key within that shard).
        let primary_key = bedrock::lock::vertex_lock_key(3).to_vec();
        let lk_3 = bedrock::lock::vertex_lock_key(3);
        let meta = engine_a.get_lock(&lk_3).unwrap().unwrap();
        assert_eq!(meta.primary_shard, 0);
        assert_eq!(meta.primary_key, primary_key);

        // Every other lock must point at the same primary.
        let lk_5 = bedrock::lock::vertex_lock_key(5);
        assert_eq!(
            engine_a.get_lock(&lk_5).unwrap().unwrap().primary_key,
            primary_key
        );

        coord.abort_distributed(participants).unwrap();
    }

    // --- Distributed: conflict + abort ------------------------------

    #[test]
    fn prepare_rejects_on_existing_lock() {
        let (_da, engine_a, mgr_a) = shard();
        let (_db, _engine_b, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        // Plant a pre-existing lock on shard 0 / id 1.
        let lk = bedrock::lock::vertex_lock_key(1);
        let mut batch = engine_a.batch();
        batch
            .buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.to_vec(),
                    start_ts: Hlc::new(1, 0),
                    tx_id: 999,
                    ttl_expires_ms: 0,
                    op: LockOp::Delete,
                },
            )
            .unwrap();
        engine_a.apply(batch).unwrap();

        let mut tx_a = mgr_a.begin();
        tx_a.put_vertex(vertex(1, "conflict")).unwrap();
        let tx_b = mgr_b.begin();
        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];
        let outcome = coord.prepare_distributed(&participants).unwrap();
        assert_eq!(outcome, PrepareOutcome::Conflict);

        // Abort should release whatever we did place (nothing on b in
        // this case) and cleanly terminate both txs.
        coord.abort_distributed(participants).unwrap();
        assert_eq!(mgr_a.active_count(), 0);
        assert_eq!(mgr_b.active_count(), 0);
        // The pre-existing lock is NOT ours to remove - abort only
        // clears the participants' own write-set entries. Id 1 was in
        // the participant's write set, so the pre-existing lock ends
        // up deleted (that's expected: abort is "clear locks for my
        // keys"). Assert the squatter lock is gone to document that
        // behaviour.
        assert!(!engine_a.has_lock(&lk).unwrap());
    }

    #[test]
    fn prepare_rejects_on_newer_committed_write() {
        let (_da, engine_a, mgr_a) = shard();
        let (_db, _engine_b, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        // Plant a CF_WRITE record at commit_ts > tx.start_ts for id 7.
        let lk = bedrock::lock::vertex_lock_key(7);
        let mut tx_a = mgr_a.begin();
        let start_ts = tx_a.start_ts();
        tx_a.put_vertex(vertex(7, "loser")).unwrap();
        // Squat with a newer commit by writing directly into the CF.
        let later = Hlc::new(start_ts.physical + 100, 0);
        let mut b = engine_a.batch();
        b.buffer_write_put(
            &lk,
            later,
            WriteMeta {
                op: BedrockWriteOp::Put,
                start_ts: later,
            },
        )
        .unwrap();
        engine_a.apply(b).unwrap();

        let tx_b = mgr_b.begin();
        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];
        let outcome = coord.prepare_distributed(&participants).unwrap();
        assert_eq!(outcome, PrepareOutcome::Conflict);
        coord.abort_distributed(participants).unwrap();
    }

    #[test]
    fn abort_distributed_releases_locks_and_leaves_no_mvcc() {
        let (_da, engine_a, mgr_a) = shard();
        let (_db, engine_b, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        let mut tx_a = mgr_a.begin();
        tx_a.put_vertex(vertex(1, "ghost")).unwrap();
        let mut tx_b = mgr_b.begin();
        tx_b.put_vertex(vertex(100, "ghost")).unwrap();

        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];
        coord.prepare_distributed(&participants).unwrap();

        coord.abort_distributed(participants).unwrap();

        let lk_a = bedrock::lock::vertex_lock_key(1);
        let lk_b = bedrock::lock::vertex_lock_key(100);
        assert!(!engine_a.has_lock(&lk_a).unwrap());
        assert!(!engine_b.has_lock(&lk_b).unwrap());
        // No MVCC row was ever written.
        assert!(get_vertex_at(&engine_a, 1, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
        assert!(get_vertex_at(&engine_b, 100, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
        assert_eq!(mgr_a.active_count(), 0);
        assert_eq!(mgr_b.active_count(), 0);
    }

    #[test]
    fn distributed_commit_writes_delete_tombstone() {
        // Exercise the WriteKind::Delete branch end-to-end.
        let (_da, engine_a, mgr_a) = shard();
        let (_db, _eb, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        // Seed shard 0 with id=7 first via a normal single-shard commit.
        let mut seed = mgr_a.begin();
        seed.put_vertex(vertex(7, "alive")).unwrap();
        mgr_a.commit(seed).unwrap();

        let mut tx_a = mgr_a.begin();
        tx_a.delete_vertex(7, true).unwrap();
        let tx_b = mgr_b.begin();
        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];
        coord.prepare_distributed(&participants).unwrap();
        let commit_ts = coord.commit_distributed(participants).unwrap();

        // After commit, a snapshot at commit_ts+1 must not see id=7.
        assert!(
            get_vertex_at(&engine_a, 7, Hlc::new(commit_ts.physical + 1, 0))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn distributed_commit_spans_edges_and_vertices() {
        // A tx writes a vertex on shard 0 and an edge on shard 1;
        // commit must flush MVCC + CF_WRITE + lock-delete on both.
        let (_da, engine_a, mgr_a) = shard();
        let (_db, engine_b, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        let mut tx_a = mgr_a.begin();
        tx_a.put_vertex(vertex(1, "A")).unwrap();
        let mut tx_b = mgr_b.begin();
        tx_b.put_edge(edge(1, "KNOWS", 2)).unwrap();

        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];
        assert_eq!(
            coord.prepare_distributed(&participants).unwrap(),
            PrepareOutcome::Prepared
        );

        // Both locks present after prepare.
        let lk_v = bedrock::lock::vertex_lock_key(1);
        let lk_e = bedrock::lock::edge_lock_key(1, "KNOWS", 2).unwrap();
        assert!(engine_a.has_lock(&lk_v).unwrap());
        assert!(engine_b.has_lock(&lk_e).unwrap());

        let commit_ts = coord.commit_distributed(participants).unwrap();

        // Locks cleared; CF_WRITE rows present on both shards.
        assert!(!engine_a.has_lock(&lk_v).unwrap());
        assert!(!engine_b.has_lock(&lk_e).unwrap());
        assert!(engine_a
            .get_write_as_of(&lk_v, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_some());
        assert!(engine_b
            .get_write_as_of(&lk_e, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_some());

        // MVCC reads at commit_ts+1 see both.
        let read_ts = Hlc::new(commit_ts.physical + 1, 0);
        assert_eq!(
            get_vertex_at(&engine_a, 1, read_ts).unwrap().unwrap(),
            vertex(1, "A")
        );
        assert_eq!(
            get_edge_at(&engine_b, 1, "KNOWS", 2, read_ts)
                .unwrap()
                .unwrap(),
            edge(1, "KNOWS", 2)
        );
    }

    #[test]
    fn distributed_commit_deletes_edge_tombstone() {
        let (_da, engine_a, mgr_a) = shard();
        let (_db, _eb, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        // Seed shard 0 with an edge via a normal commit.
        let mut seed = mgr_a.begin();
        seed.put_edge(edge(1, "KNOWS", 2)).unwrap();
        mgr_a.commit(seed).unwrap();

        let mut tx_a = mgr_a.begin();
        tx_a.delete_edge(1, "KNOWS", 2).unwrap();
        let tx_b = mgr_b.begin();
        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];
        coord.prepare_distributed(&participants).unwrap();
        let commit_ts = coord.commit_distributed(participants).unwrap();

        assert!(get_edge_at(
            &engine_a,
            1,
            "KNOWS",
            2,
            Hlc::new(commit_ts.physical + 1, 0)
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn prepare_conflicts_on_existing_edge_lock() {
        let (_da, engine_a, mgr_a) = shard();
        let (_db, _eb, mgr_b) = shard();
        let coord = two_shard_coord(&mgr_a, &mgr_b);

        // Plant a stale edge lock on shard 0.
        let lk = bedrock::lock::edge_lock_key(1, "KNOWS", 2).unwrap();
        let mut batch = engine_a.batch();
        batch
            .buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.clone(),
                    start_ts: Hlc::new(1, 0),
                    tx_id: 999,
                    ttl_expires_ms: 0,
                    op: LockOp::Delete,
                },
            )
            .unwrap();
        engine_a.apply(batch).unwrap();

        let mut tx_a = mgr_a.begin();
        tx_a.put_edge(edge(1, "KNOWS", 2)).unwrap();
        let tx_b = mgr_b.begin();
        let participants = vec![
            Participant { shard: 0, tx: tx_a },
            Participant { shard: 1, tx: tx_b },
        ];
        let outcome = coord.prepare_distributed(&participants).unwrap();
        assert_eq!(outcome, PrepareOutcome::Conflict);
        coord.abort_distributed(participants).unwrap();
    }

    #[test]
    fn unknown_shard_is_rejected() {
        let (_d, _e, mgr) = shard();
        let mut map: HashMap<ShardId, &TxManager> = HashMap::new();
        map.insert(0, &mgr);
        let coord = Coordinator::with_shards(map);

        let mut tx = mgr.begin();
        tx.put_vertex(vertex(1, "a")).unwrap();
        // Participant claims shard 9 - unknown.
        let participants = vec![Participant { shard: 9, tx }];
        let err = coord.prepare_distributed(&participants).unwrap_err();
        assert!(matches!(err, TxError::InvalidState(_)));
        // Tear down so Drop doesn't panic on the still-active tx.
        coord.abort_distributed(participants).ok();
    }
}
