//! Orphan-lock resolver for Percolator 2PC.
//!
//! A reader that encounters a lock on an entity must decide whether
//! the owning transaction is still alive, already committed, or dead.
//! The coordinator-driven path (`transaxxxtion::twopc`) is responsible
//! for happy-path commits; the resolver covers the case where the
//! coordinator crashed - or is simply slow - between prewrite and
//! finalise. Three possible outcomes:
//!
//! * **Committed** - the primary's `CF_WRITE` carries a record whose
//!   `start_ts` matches the orphan's. The tx succeeded; any secondary
//!   lock is "just missing a tick" and the reader can roll it forward
//!   (materialise the MVCC version + `CF_WRITE` record + clear lock).
//! * **Aborted** - the primary lock is gone (or TTL-expired) and no
//!   `CF_WRITE` entry exists at the orphan's `start_ts`. The coordinator
//!   never reached the decision point; the secondary can be safely
//!   rolled back by deleting the lock. No MVCC state was ever exposed.
//! * **Pending** - the primary lock is still live and unexpired. The
//!   reader must wait (or abort its own tx with a `WriteConflict`).
//!
//! Classification is hidden behind a [`PrimaryProbe`] trait so the same
//! resolver code drives both the local-engine path (same-shard or
//! shared-node primary) and the cross-shard path that will be layered
//! on in as a gRPC call.
//!
//! # Atomicity
//!
//! Roll-forward and roll-back both apply through a single
//! [`GraphBatch`], so the entity never shows an inconsistent state to
//! a concurrent reader - either the lock is there (pending), or the
//! `CF_WRITE` record + MVCC row are there together (committed), or
//! neither (aborted).
//!
//! [`GraphBatch`]: crate::batch::GraphBatch

use prost::Message;
use rhizome_proto::v1::{Edge, Vertex};

use crate::engine::BedrockEngine;
use crate::error::{BedrockError, Result};
use crate::keys;
use crate::lock::{decode_lock_key, LockKind, LockMeta, LockOp};
use crate::write_col::{WriteMeta, WriteOp};
use rhizome_common::hlc::Hlc;

/// Fate of a transaction as reported by the primary shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxStatus {
    /// Primary lock is present and not past its TTL - tx in flight.
    Pending,
    /// Primary reached its decision point; `commit_ts` is the value
    /// written into `CF_WRITE` and `op` mirrors the primary's write
    /// direction.
    Committed { commit_ts: Hlc, op: WriteOp },
    /// No primary commit, and either no primary lock or a TTL-expired
    /// one. Tx was rolled back or never reached prepare.
    Aborted,
}

/// Discovers the primary's fate. Concrete impls:
///
/// * [`LocalPrimaryProbe`] - primary shard is accessible as a local
///   `BedrockEngine`. Used inside a single node and in tests.
/// * Future: a network probe issuing gRPC `TransactionService.Probe`
///   calls.
pub trait PrimaryProbe {
    /// Classify the tx that owns `primary_key` with `start_ts`, where
    /// `primary_shard` is the shard the lock names as its primary.
    /// `now_ms` is the resolver's notion of wall-clock time for the
    /// TTL check. A probe that cannot determine the answer (e.g. a
    /// local probe seeing a primary on a foreign shard) MUST return
    /// [`TxStatus::Pending`] so the caller falls back to waiting
    /// rather than rolling back a secondary that might still be live.
    fn classify(
        &self,
        primary_shard: u32,
        primary_key: &[u8],
        start_ts: Hlc,
        now_ms: u64,
    ) -> Result<TxStatus>;
}

/// Local-engine probe. Used when the primary lives on the same node
/// (single-shard deployments and the same-shard branch of distributed
/// tx). A cross-shard classify request is resolved conservatively as
/// [`TxStatus::Pending`]; cross-shard probing lands with the network
/// probe in.
pub struct LocalPrimaryProbe<'a> {
    engine: &'a BedrockEngine,
    local_shard: u32,
}

impl<'a> LocalPrimaryProbe<'a> {
    /// New probe bound to a single shard id. Use `0` for single-shard
    /// setups.
    #[must_use]
    pub const fn new(engine: &'a BedrockEngine, local_shard: u32) -> Self {
        Self {
            engine,
            local_shard,
        }
    }
}

impl PrimaryProbe for LocalPrimaryProbe<'_> {
    fn classify(
        &self,
        primary_shard: u32,
        primary_key: &[u8],
        start_ts: Hlc,
        now_ms: u64,
    ) -> Result<TxStatus> {
        if primary_shard != self.local_shard {
            // We cannot observe the remote primary's state, so declare
            // Pending and let the caller back off. This is the safe
            // default: rolling back a cross-shard secondary on an
            // Aborted misclassification would lose a committed write.
            return Ok(TxStatus::Pending);
        }
        // CF_WRITE is the atomic decision point. If a commit record
        // for this start_ts exists, the tx is Committed regardless of
        // whether the primary lock has been cleaned up yet. Checking
        // the write column first also handles the window between
        // "write flushed" and "lock deleted" within the primary's own
        // atomic batch - theoretically they land together, but this
        // ordering keeps the resolver robust to any storage-level
        // partial visibility a future implementation might expose.
        if let Some((commit_ts, w)) = self
            .engine
            .find_commit_for_start_ts(primary_key, start_ts)?
        {
            return Ok(TxStatus::Committed {
                commit_ts,
                op: w.op,
            });
        }
        // No commit record. A live, not-expired primary lock means
        // the tx is still in flight. `start_ts` alone identifies the
        // tx - HLC guarantees each tx gets a unique one - so we don't
        // need tx_id here.
        if let Some(meta) = self.engine.get_lock(primary_key)? {
            if meta.start_ts == start_ts && !meta.is_expired(now_ms) {
                return Ok(TxStatus::Pending);
            }
        }
        Ok(TxStatus::Aborted)
    }
}

/// Outcome of a single [`LockResolver::resolve`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveReport {
    /// The secondary was rolled forward: MVCC row written at
    /// `commit_ts`, `CF_WRITE` record present, lock removed.
    RolledForward(Hlc),
    /// The secondary was rolled back: lock removed, no MVCC state
    /// created.
    RolledBack,
    /// Tx is still in flight; the resolver did nothing.
    Pending,
}

/// Resolves orphan locks on a specific engine. The generic `P`
/// plugs in the probe strategy - a local engine lookup or a future
/// network call.
pub struct LockResolver<'a, P: PrimaryProbe> {
    engine: &'a BedrockEngine,
    probe: P,
}

impl<'a, P: PrimaryProbe> LockResolver<'a, P> {
    pub const fn new(engine: &'a BedrockEngine, probe: P) -> Self {
        Self { engine, probe }
    }

    /// Resolve the lock at `lock_key`. `lock` is the decoded record
    /// (typically fetched by the caller right before this call so
    /// that both the resolver and the reader agree on the snapshot).
    /// `now_ms` feeds the TTL check on the primary's lock.
    pub fn resolve(&self, lock_key: &[u8], lock: &LockMeta, now_ms: u64) -> Result<ResolveReport> {
        match self
            .probe
            .classify(lock.primary_shard, &lock.primary_key, lock.start_ts, now_ms)?
        {
            TxStatus::Pending => Ok(ResolveReport::Pending),
            TxStatus::Committed { commit_ts, op } => {
                commit_lock(self.engine, lock_key, lock, commit_ts, Some(op))?;
                Ok(ResolveReport::RolledForward(commit_ts))
            }
            TxStatus::Aborted => {
                abort_lock(self.engine, lock_key)?;
                Ok(ResolveReport::RolledBack)
            }
        }
    }
}

impl<'a> LockResolver<'a, LocalPrimaryProbe<'a>> {
    /// Convenience constructor for the common single-shard case:
    /// resolver wired to a [`LocalPrimaryProbe`] over the same engine.
    /// Production wiring (the `RhizomeServiceState::build_resolver`
    /// helper) and unit tests both go through this - a probe whose
    /// primary lives elsewhere needs an explicit
    /// `LockResolver::new(engine, custom_probe)`.
    #[must_use]
    pub fn local(engine: &'a BedrockEngine, local_shard: u32) -> Self {
        Self::new(engine, LocalPrimaryProbe::new(engine, local_shard))
    }
}

/// Roll forward a prepared lock into its final committed form: the
/// lock's intent payload is materialised into MVCC at `commit_ts`, a
/// matching `CF_WRITE` record is appended, and the lock itself is
/// deleted - all in one atomic batch, so readers never observe a gap.
///
/// `primary_op` is the op reported by the primary's `CF_WRITE` row
/// (`None` when the caller *is* the primary and already knows). When
/// provided, the secondary's lock op must match; a mismatch is an
/// invariant violation and surfaces as [`BedrockError::InvalidValue`].
///
/// This is the primitive used both by the orphan-lock [`LockResolver`]
/// (which learns the outcome via a [`PrimaryProbe`]) and by the
/// `TxService.Commit` RPC handler (which is *told* the commit timestamp
/// by the coordinator). Exposing it publicly avoids duplicating the
/// vertex-vs-edge, put-vs-delete dispatch logic in two places.
pub fn commit_lock(
    engine: &BedrockEngine,
    lock_key: &[u8],
    lock: &LockMeta,
    commit_ts: Hlc,
    primary_op: Option<WriteOp>,
) -> Result<()> {
    let (kind, identity) = decode_lock_key(lock_key)?;
    let local_op = match &lock.op {
        LockOp::Put(_) => WriteOp::Put,
        LockOp::Delete => WriteOp::Delete,
    };
    if let Some(p_op) = primary_op {
        if local_op != p_op {
            return Err(BedrockError::InvalidValue(format!(
                "commit_lock op mismatch: lock says {local_op:?}, primary says {p_op:?}"
            )));
        }
    }
    let mut batch = engine.batch();
    match (kind, &lock.op) {
        (LockKind::Vertex, LockOp::Put(bytes)) => {
            let vertex = Vertex::decode(bytes.as_slice())
                .map_err(|e| BedrockError::InvalidValue(format!("vertex payload: {e}")))?;
            batch.put_vertex_versioned(&vertex, commit_ts)?;
        }
        (LockKind::Vertex, LockOp::Delete) => {
            let id_bytes: [u8; 8] = identity
                .try_into()
                .map_err(|_| BedrockError::InvalidKey("vertex identity must be 8 bytes".into()))?;
            let id = u64::from_be_bytes(id_bytes);
            batch.delete_vertex_versioned(id, commit_ts)?;
        }
        (LockKind::Edge, LockOp::Put(bytes)) => {
            let edge = Edge::decode(bytes.as_slice())
                .map_err(|e| BedrockError::InvalidValue(format!("edge payload: {e}")))?;
            batch.put_edge_versioned(&edge, commit_ts)?;
        }
        (LockKind::Edge, LockOp::Delete) => {
            let (from, et, to) = keys::decode_edge_key(identity)?;
            batch.delete_edge_versioned(from, &et, to, commit_ts)?;
        }
    }
    batch.buffer_write_put(
        lock_key,
        commit_ts,
        WriteMeta {
            op: local_op,
            start_ts: lock.start_ts,
        },
    )?;
    batch.buffer_lock_delete(lock_key)?;
    engine.apply(batch)?;
    Ok(())
}

/// Roll back a prepared lock: delete the lock record. No MVCC state
/// was ever exposed so there is nothing to undo on that side.
/// Idempotent - deleting a missing key is a no-op.
pub fn abort_lock(engine: &BedrockEngine, lock_key: &[u8]) -> Result<()> {
    let mut batch = engine.batch();
    batch.buffer_lock_delete(lock_key)?;
    engine.apply(batch)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lock::{edge_lock_key, vertex_lock_key};
    use crate::mvcc::{get_edge_at, get_vertex_at};
    use crate::value;
    use rhizome_proto::v1::{Edge, Vertex};
    use tempfile::TempDir;

    fn engine() -> (TempDir, BedrockEngine) {
        let dir = TempDir::new().unwrap();
        let e = BedrockEngine::open(dir.path()).unwrap();
        (dir, e)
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

    // Plant a CF_LOCK + CF_WRITE pair as if some coordinator got
    // halfway through.
    fn plant_orphan_put_vertex(e: &BedrockEngine, v: &Vertex, start_ts: Hlc) -> Vec<u8> {
        let lk = vertex_lock_key(v.id).to_vec();
        let mut batch = e.batch();
        batch
            .buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.clone(),
                    start_ts,
                    tx_id: 42,
                    ttl_expires_ms: 0,
                    op: LockOp::Put(value::encode_vertex(v)),
                },
            )
            .unwrap();
        e.apply(batch).unwrap();
        lk
    }

    #[test]
    fn pending_when_primary_lock_still_held() {
        let (_d, e) = engine();
        let v = vertex(1, "A");
        let start_ts = Hlc::new(100, 0);
        let lk = plant_orphan_put_vertex(&e, &v, start_ts);
        let lock = e.get_lock(&lk).unwrap().unwrap();

        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        // No CF_WRITE exists yet, and lock has no TTL (ttl=0 = never
        // expires). Resolver must report Pending.
        let report = resolver.resolve(&lk, &lock, u64::MAX).unwrap();
        assert_eq!(report, ResolveReport::Pending);

        // Lock untouched; no MVCC version appeared.
        assert!(e.has_lock(&lk).unwrap());
        assert!(get_vertex_at(&e, 1, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
    }

    #[test]
    fn aborted_when_no_lock_and_no_commit() {
        let (_d, e) = engine();
        // Plant a lock, then pretend the primary rolled back by
        // deleting the primary lock directly. The secondary lock is
        // still sitting there pointing at a vanished primary.
        let v = vertex(5, "zombie");
        let start_ts = Hlc::new(100, 0);
        let primary_key = plant_orphan_put_vertex(&e, &v, start_ts);
        // Construct a secondary on a different key pointing to the
        // primary at `primary_key`.
        let secondary_key = vertex_lock_key(99).to_vec();
        let mut batch = e.batch();
        batch
            .buffer_lock_put(
                &secondary_key,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: primary_key.clone(),
                    start_ts,
                    tx_id: 42,
                    ttl_expires_ms: 0,
                    op: LockOp::Put(value::encode_vertex(&vertex(99, "zombie2"))),
                },
            )
            .unwrap();
        // Now drop the primary lock (primary rollback).
        batch.buffer_lock_delete(&primary_key).unwrap();
        e.apply(batch).unwrap();

        let lock = e.get_lock(&secondary_key).unwrap().unwrap();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let report = resolver.resolve(&secondary_key, &lock, 0).unwrap();
        assert_eq!(report, ResolveReport::RolledBack);

        // Secondary lock gone; no MVCC row for id=99 ever created.
        assert!(!e.has_lock(&secondary_key).unwrap());
        assert!(get_vertex_at(&e, 99, Hlc::new(u64::MAX, u32::MAX))
            .unwrap()
            .is_none());
    }

    #[test]
    fn committed_roll_forward_writes_mvcc_and_write_record() {
        let (_d, e) = engine();
        let v = vertex(7, "hero");
        let start_ts = Hlc::new(100, 0);
        let commit_ts = Hlc::new(150, 0);
        let primary_key = plant_orphan_put_vertex(&e, &v, start_ts);

        // Simulate: the primary flushed its CF_WRITE + dropped its
        // lock, but this secondary (same key for simplicity) still has
        // a stale lock from a crashed coordinator leg.
        let mut batch = e.batch();
        batch
            .buffer_write_put(
                &primary_key,
                commit_ts,
                WriteMeta {
                    op: WriteOp::Put,
                    start_ts,
                },
            )
            .unwrap();
        e.apply(batch).unwrap();

        let lock = e.get_lock(&primary_key).unwrap().unwrap();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let report = resolver.resolve(&primary_key, &lock, 0).unwrap();
        assert_eq!(report, ResolveReport::RolledForward(commit_ts));

        // Lock gone; MVCC visible at commit_ts; CF_WRITE record
        // carries our start_ts.
        assert!(!e.has_lock(&primary_key).unwrap());
        let seen = get_vertex_at(&e, 7, Hlc::new(200, 0)).unwrap().unwrap();
        assert_eq!(seen, v);
    }

    #[test]
    fn committed_delete_roll_forward_tombstones_vertex() {
        let (_d, e) = engine();
        let start_ts = Hlc::new(100, 0);
        let commit_ts = Hlc::new(150, 0);

        // Seed a live vertex first so the tombstone is observable.
        let mut seed = e.batch();
        seed.put_vertex_versioned(&vertex(7, "alive"), Hlc::new(50, 0))
            .unwrap();
        e.apply(seed).unwrap();

        let lk = vertex_lock_key(7).to_vec();
        let mut batch = e.batch();
        batch
            .buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.clone(),
                    start_ts,
                    tx_id: 9,
                    ttl_expires_ms: 0,
                    op: LockOp::Delete,
                },
            )
            .unwrap();
        batch
            .buffer_write_put(
                &lk,
                commit_ts,
                WriteMeta {
                    op: WriteOp::Delete,
                    start_ts,
                },
            )
            .unwrap();
        e.apply(batch).unwrap();

        let lock = e.get_lock(&lk).unwrap().unwrap();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let report = resolver.resolve(&lk, &lock, 0).unwrap();
        assert_eq!(report, ResolveReport::RolledForward(commit_ts));

        // Reader past commit_ts must see the tombstone (vertex gone);
        // reader at start_ts still sees the seeded version.
        assert!(get_vertex_at(&e, 7, Hlc::new(200, 0)).unwrap().is_none());
        assert_eq!(
            get_vertex_at(&e, 7, Hlc::new(75, 0)).unwrap().unwrap(),
            vertex(7, "alive")
        );
    }

    #[test]
    fn committed_edge_roll_forward() {
        let (_d, e) = engine();
        let start_ts = Hlc::new(100, 0);
        let commit_ts = Hlc::new(150, 0);
        let edge_val = edge(1, "KNOWS", 2);
        let lk = edge_lock_key(1, "KNOWS", 2).unwrap();

        let mut batch = e.batch();
        batch
            .buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.clone(),
                    start_ts,
                    tx_id: 3,
                    ttl_expires_ms: 0,
                    op: LockOp::Put(value::encode_edge(&edge_val)),
                },
            )
            .unwrap();
        batch
            .buffer_write_put(
                &lk,
                commit_ts,
                WriteMeta {
                    op: WriteOp::Put,
                    start_ts,
                },
            )
            .unwrap();
        e.apply(batch).unwrap();

        let lock = e.get_lock(&lk).unwrap().unwrap();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let report = resolver.resolve(&lk, &lock, 0).unwrap();
        assert_eq!(report, ResolveReport::RolledForward(commit_ts));

        let seen = get_edge_at(&e, 1, "KNOWS", 2, Hlc::new(200, 0))
            .unwrap()
            .unwrap();
        assert_eq!(seen, edge_val);
    }

    #[test]
    fn ttl_expired_primary_with_no_commit_is_aborted() {
        let (_d, e) = engine();
        let start_ts = Hlc::new(100, 0);
        let lk = vertex_lock_key(7).to_vec();
        let mut batch = e.batch();
        batch
            .buffer_lock_put(
                &lk,
                &LockMeta {
                    primary_shard: 0,
                    primary_key: lk.clone(),
                    start_ts,
                    tx_id: 9,
                    ttl_expires_ms: 1_000,
                    op: LockOp::Put(value::encode_vertex(&vertex(7, "ghost"))),
                },
            )
            .unwrap();
        e.apply(batch).unwrap();

        let lock = e.get_lock(&lk).unwrap().unwrap();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        // now_ms = 2_000 > ttl_expires_ms = 1_000 -> expired -> Aborted.
        let report = resolver.resolve(&lk, &lock, 2_000).unwrap();
        assert_eq!(report, ResolveReport::RolledBack);
        assert!(!e.has_lock(&lk).unwrap());
    }

    #[test]
    fn roll_forward_rejects_op_mismatch_between_lock_and_primary() {
        // A corrupt/injected state: lock says Put, primary CF_WRITE
        // says Delete. Resolver must refuse to modify MVCC.
        let (_d, e) = engine();
        let v = vertex(7, "victim");
        let start_ts = Hlc::new(100, 0);
        let commit_ts = Hlc::new(150, 0);
        let lk = plant_orphan_put_vertex(&e, &v, start_ts);

        let mut batch = e.batch();
        batch
            .buffer_write_put(
                &lk,
                commit_ts,
                WriteMeta {
                    op: WriteOp::Delete,
                    start_ts,
                },
            )
            .unwrap();
        e.apply(batch).unwrap();

        let lock = e.get_lock(&lk).unwrap().unwrap();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        let err = resolver.resolve(&lk, &lock, 0).unwrap_err();
        assert!(matches!(err, BedrockError::InvalidValue(_)));
        // Lock and CF_WRITE both unchanged - resolver refused to act.
        assert!(e.has_lock(&lk).unwrap());
    }

    #[test]
    fn cross_shard_primary_is_reported_as_pending() {
        // Secondary on shard 0 points at a primary on shard 7. The
        // LocalPrimaryProbe (bound to shard 0) has no way to see the
        // remote primary, so it must stay conservative and report
        // Pending - even when the local CF_WRITE is empty, which a
        // naive same-shard classifier would misread as Aborted.
        let (_d, e) = engine();
        let v = vertex(7, "remote-primary");
        let start_ts = Hlc::new(100, 0);
        let secondary_key = vertex_lock_key(v.id).to_vec();
        let primary_key = vertex_lock_key(1234).to_vec();
        let mut batch = e.batch();
        batch
            .buffer_lock_put(
                &secondary_key,
                &LockMeta {
                    primary_shard: 7,
                    primary_key,
                    start_ts,
                    tx_id: 42,
                    ttl_expires_ms: 0,
                    op: LockOp::Put(value::encode_vertex(&v)),
                },
            )
            .unwrap();
        e.apply(batch).unwrap();

        let lock = e.get_lock(&secondary_key).unwrap().unwrap();
        let resolver = LockResolver::new(&e, LocalPrimaryProbe::new(&e, 0));
        assert_eq!(
            resolver.resolve(&secondary_key, &lock, 0).unwrap(),
            ResolveReport::Pending
        );
        // Secondary lock preserved - nothing was rolled back.
        assert!(e.has_lock(&secondary_key).unwrap());
    }
}
