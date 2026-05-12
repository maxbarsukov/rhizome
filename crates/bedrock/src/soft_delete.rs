//! Soft-delete with TTL.
//!
//! A soft-delete is a deletion the user can *undo* within a time
//! window. Internally it is three things written in one atomic batch:
//!
//!   1. Remove the live row from `CF_VERTICES` / `CF_EDGES_OUT+IN` so
//!      current reads see `None`.
//!   2. Write an MVCC tombstone at `deleted_at` so snapshot reads at or
//!      after `deleted_at` also see `None` - parity with the hard
//!      delete path.
//!   3. Record a [`TombstoneRecord`] in `CF_TOMBSTONE` keyed by entity
//!      identity. The record carries `deleted_at` and `expires_at`
//!      timestamps; readers use it to find the soft-deleted entity for
//!      restore, and `purge_expired_tombstones` uses `expires_at` as
//!      the garbage-collection pivot.
//!
//! Restore reads the last pre-tombstone MVCC version of the entity,
//! writes a new MVCC version at `restore_at`, refreshes the live row,
//! and drops the `CF_TOMBSTONE` row. Everything lands in one batch.
//!
//! # Key layout for `CF_TOMBSTONE`
//!
//! | Kind    | Key bytes                                      |
//! |---------|------------------------------------------------|
//! | Vertex  | `[0x01][id:8]` - 9 bytes                       |
//! | Edge    | `[0x02][from:8][et_len:2][et_bytes][to:8]`     |
//!
//! # Value layout
//!
//! `[deleted_hlc:12][expires_hlc:12]` = 24 bytes, both HLCs big-endian.
//!
//! # Invariants
//!
//! * A live row and a tombstone for the same entity **never coexist** -
//!   any write path that produces one drops the other in the same batch.
//! * Restore is a no-op if there is no tombstone (returns `Ok(false)`).
//! * Restore is rejected (returns `Ok(false)`) if the tombstone has
//!   expired at `now >= expires_at`. The caller must hard-delete via
//!   `purge_expired_tombstones` before re-using the identity.
//! * `purge_expired_tombstones` only removes the `CF_TOMBSTONE` row
//!   itself; the MVCC tombstone stays until the MVCC prune path runs.

use std::time::Duration;

use rocksdb::WriteBatch;

use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Edge, Vertex};

use crate::engine::BedrockEngine;
use crate::error::{BedrockError, Result};
use crate::{keys, mvcc, value};

const KIND_VERTEX: u8 = 0x01;
const KIND_EDGE: u8 = 0x02;

const HLC_BYTES: usize = 12;
const RECORD_BYTES: usize = 2 * HLC_BYTES;

/// Identifies a soft-deletable entity. Used for tombstone key encoding
/// and for the public `purge_expired_tombstones` return channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TombstoneTarget {
    Vertex(u64),
    Edge {
        from: u64,
        edge_type: String,
        to: u64,
    },
}

/// A soft-delete marker persisted in `CF_TOMBSTONE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TombstoneRecord {
    pub deleted_at: Hlc,
    pub expires_at: Hlc,
}

impl TombstoneRecord {
    /// `true` if the tombstone window has passed at `now`. Expiry is
    /// inclusive on the upper bound - restore at `now == expires_at` is
    /// already too late.
    #[must_use]
    pub fn is_expired(&self, now: Hlc) -> bool {
        now >= self.expires_at
    }

    fn encode(self) -> [u8; RECORD_BYTES] {
        let mut out = [0u8; RECORD_BYTES];
        out[0..HLC_BYTES].copy_from_slice(&self.deleted_at.encode());
        out[HLC_BYTES..].copy_from_slice(&self.expires_at.encode());
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != RECORD_BYTES {
            return Err(BedrockError::InvalidValue(format!(
                "tombstone record must be {RECORD_BYTES} bytes, got {}",
                bytes.len()
            )));
        }
        let deleted_bytes: [u8; HLC_BYTES] = bytes[0..HLC_BYTES].try_into().unwrap();
        let expires_bytes: [u8; HLC_BYTES] = bytes[HLC_BYTES..].try_into().unwrap();
        Ok(Self {
            deleted_at: Hlc::decode(deleted_bytes),
            expires_at: Hlc::decode(expires_bytes),
        })
    }
}

/// Encode a vertex tombstone key `[0x01][id:8]`.
#[must_use]
pub fn vertex_tombstone_key(id: u64) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[0] = KIND_VERTEX;
    out[1..].copy_from_slice(&id.to_be_bytes());
    out
}

/// Encode an edge tombstone key `[0x02][from][et_len][et][to]`.
pub fn edge_tombstone_key(from: u64, edge_type: &str, to: u64) -> Result<Vec<u8>> {
    let identity = mvcc::edge_identity_prefix(from, edge_type, to)?;
    let mut out = Vec::with_capacity(1 + identity.len());
    out.push(KIND_EDGE);
    out.extend_from_slice(&identity);
    Ok(out)
}

/// Compute `deleted_at + ttl` in HLC space, capping at `Hlc::MAX`.
/// Only the physical component advances; logical is zeroed.
fn expiry(deleted_at: Hlc, ttl: Duration) -> Hlc {
    let add_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
    let physical = deleted_at.physical.saturating_add(add_ms);
    Hlc::new(physical, 0)
}

impl BedrockEngine {
    /// Soft-delete a vertex. Removes the live row, writes an MVCC
    /// tombstone at `ts`, and records a restore window of `ttl`.
    ///
    /// The entity's edges are intentionally untouched - the caller
    /// decides whether soft-delete cascades (the control plane does:
    /// see `rhizome-node`).
    pub fn soft_delete_vertex(&self, id: u64, ts: Hlc, ttl: Duration) -> Result<TombstoneRecord> {
        let record = TombstoneRecord {
            deleted_at: ts,
            expires_at: expiry(ts, ttl),
        };
        let mut batch = WriteBatch::default();
        batch.delete_cf(self.cf_vertices()?, keys::vertex_key(id));
        batch.put_cf(
            self.cf_mvcc_vertices()?,
            mvcc::vertex_mvcc_key(id, ts),
            mvcc::encode_vertex_value(None),
        );
        batch.put_cf(
            self.cf_tombstone()?,
            vertex_tombstone_key(id),
            record.encode(),
        );
        self.inner_db().write(batch)?;
        Ok(record)
    }

    /// Soft-delete an edge. Removes both directional live rows, writes
    /// an MVCC tombstone, and records a restore window.
    pub fn soft_delete_edge(
        &self,
        from: u64,
        edge_type: &str,
        to: u64,
        ts: Hlc,
        ttl: Duration,
    ) -> Result<TombstoneRecord> {
        let record = TombstoneRecord {
            deleted_at: ts,
            expires_at: expiry(ts, ttl),
        };
        let mut batch = WriteBatch::default();
        batch.delete_cf(
            self.cf_edges_out()?,
            keys::edge_out_key(from, edge_type, to)?,
        );
        batch.delete_cf(self.cf_edges_in()?, keys::edge_in_key(from, edge_type, to)?);
        mvcc::delete_versioned_edge_into_batch(&mut batch, self, from, edge_type, to, ts)?;
        batch.put_cf(
            self.cf_tombstone()?,
            edge_tombstone_key(from, edge_type, to)?,
            record.encode(),
        );
        self.inner_db().write(batch)?;
        Ok(record)
    }

    /// Look up the tombstone for vertex `id`, if any.
    pub fn tombstone_of_vertex(&self, id: u64) -> Result<Option<TombstoneRecord>> {
        let cf = self.cf_tombstone()?;
        match self.inner_db().get_cf(cf, vertex_tombstone_key(id))? {
            Some(bytes) => TombstoneRecord::decode(&bytes).map(Some),
            None => Ok(None),
        }
    }

    /// Look up the tombstone for an edge, if any.
    pub fn tombstone_of_edge(
        &self,
        from: u64,
        edge_type: &str,
        to: u64,
    ) -> Result<Option<TombstoneRecord>> {
        let cf = self.cf_tombstone()?;
        match self
            .inner_db()
            .get_cf(cf, edge_tombstone_key(from, edge_type, to)?)?
        {
            Some(bytes) => TombstoneRecord::decode(&bytes).map(Some),
            None => Ok(None),
        }
    }

    /// Restore a soft-deleted vertex if the TTL window has not elapsed.
    ///
    /// Returns `Ok(Some(v))` with the restored vertex, `Ok(None)` if
    /// there is no tombstone or the tombstone has expired at `now`.
    /// The restored value is the pre-tombstone MVCC version; a fresh
    /// MVCC version at `restore_at` is written to mark the rebirth.
    pub fn restore_vertex(&self, id: u64, now: Hlc, restore_at: Hlc) -> Result<Option<Vertex>> {
        let Some(record) = self.tombstone_of_vertex(id)? else {
            return Ok(None);
        };
        if record.is_expired(now) {
            return Ok(None);
        }
        // The MVCC row immediately before `deleted_at` is the last
        // live version. Search at (deleted_at, with logical zeroed)
        // minus one tick - using ZERO-logical `deleted_at` then
        // decrementing is fiddly; seek_for_prev to `deleted_at - 1
        // logical unit` by subtracting from logical, falling back to
        // physical. We instead reuse get_vertex_as_of with a timestamp
        // strictly less than deleted_at.
        let before = predecessor_hlc(record.deleted_at);
        let Some(previous) = self.get_vertex_as_of(id, before)? else {
            // Tombstone present but no prior version - malformed state.
            // Refuse the restore and leave the tombstone for the caller
            // to inspect / purge.
            return Ok(None);
        };

        let mut batch = WriteBatch::default();
        batch.put_cf(
            self.cf_vertices()?,
            keys::vertex_key(id),
            value::encode_vertex(&previous),
        );
        batch.put_cf(
            self.cf_mvcc_vertices()?,
            mvcc::vertex_mvcc_key(id, restore_at),
            mvcc::encode_vertex_value(Some(&previous)),
        );
        batch.delete_cf(self.cf_tombstone()?, vertex_tombstone_key(id));
        self.inner_db().write(batch)?;
        Ok(Some(previous))
    }

    /// Restore a soft-deleted edge. Mirrors
    /// [`BedrockEngine::restore_vertex`].
    pub fn restore_edge(
        &self,
        from: u64,
        edge_type: &str,
        to: u64,
        now: Hlc,
        restore_at: Hlc,
    ) -> Result<Option<Edge>> {
        let Some(record) = self.tombstone_of_edge(from, edge_type, to)? else {
            return Ok(None);
        };
        if record.is_expired(now) {
            return Ok(None);
        }
        let before = predecessor_hlc(record.deleted_at);
        let Some(previous) = self.get_edge_as_of(from, edge_type, to, before)? else {
            return Ok(None);
        };

        let mut batch = WriteBatch::default();
        let out_key = keys::edge_out_key(from, edge_type, to)?;
        let in_key = keys::edge_in_key(from, edge_type, to)?;
        let encoded = value::encode_edge(&previous);
        batch.put_cf(self.cf_edges_out()?, out_key, &encoded);
        batch.put_cf(self.cf_edges_in()?, in_key, &encoded);
        mvcc::put_versioned_edge_into_batch(&mut batch, self, &previous, restore_at)?;
        batch.delete_cf(
            self.cf_tombstone()?,
            edge_tombstone_key(from, edge_type, to)?,
        );
        self.inner_db().write(batch)?;
        Ok(Some(previous))
    }

    /// Delete every `CF_TOMBSTONE` row whose `expires_at <= now`.
    ///
    /// Returns the targets it removed so the caller can escalate to
    /// hard-delete (purge MVCC rows, free identity, etc.) if desired.
    /// The MVCC tombstones themselves are left in place; they fall
    /// under `prune_mvcc_before`.
    pub fn purge_expired_tombstones(&self, now: Hlc) -> Result<Vec<TombstoneTarget>> {
        let cf = self.cf_tombstone()?;
        let mut purged: Vec<TombstoneTarget> = Vec::new();
        let mut batch = WriteBatch::default();
        for item in self
            .inner_db()
            .iterator_cf(cf, rocksdb::IteratorMode::Start)
        {
            let (raw_k, raw_v) = item?;
            let record = TombstoneRecord::decode(&raw_v)?;
            if !record.is_expired(now) {
                continue;
            }
            let target = decode_tombstone_key(&raw_k)?;
            purged.push(target);
            batch.delete_cf(cf, raw_k);
        }
        if !purged.is_empty() {
            self.inner_db().write(batch)?;
        }
        Ok(purged)
    }
}

fn decode_tombstone_key(bytes: &[u8]) -> Result<TombstoneTarget> {
    match bytes.first() {
        Some(&KIND_VERTEX) => {
            if bytes.len() != 9 {
                return Err(BedrockError::InvalidKey(format!(
                    "vertex tombstone key must be 9 bytes, got {}",
                    bytes.len()
                )));
            }
            let id = u64::from_be_bytes(bytes[1..9].try_into().unwrap());
            Ok(TombstoneTarget::Vertex(id))
        }
        Some(&KIND_EDGE) => {
            let (from, edge_type, to) = keys::decode_edge_key(&bytes[1..])?;
            Ok(TombstoneTarget::Edge {
                from,
                edge_type,
                to,
            })
        }
        Some(&k) => Err(BedrockError::InvalidKey(format!(
            "unknown tombstone kind tag 0x{k:02x}"
        ))),
        None => Err(BedrockError::InvalidKey("empty tombstone key".into())),
    }
}

/// HLC strictly less than `ts` (for `seek_for_prev` at deleted_at-epsilon).
/// `(p, 0)` backs off to `(p-1, u32::MAX)`. `(0, 0)` stays at ZERO.
fn predecessor_hlc(ts: Hlc) -> Hlc {
    if ts.logical > 0 {
        Hlc::new(ts.physical, ts.logical - 1)
    } else if ts.physical > 0 {
        Hlc::new(ts.physical - 1, u32::MAX)
    } else {
        Hlc::ZERO
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_proto::v1::{Edge, Vertex};

    fn vertex(id: u64, t: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: t.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn edge(from: u64, to: u64, et: &str, w: f64) -> Edge {
        Edge {
            from,
            to,
            edge_type: et.into(),
            weight: w,
            properties: vec![],
            updated_at: None,
        }
    }

    fn open() -> (tempfile::TempDir, BedrockEngine) {
        let d = tempfile::tempdir().unwrap();
        let e = BedrockEngine::open(d.path()).unwrap();
        (d, e)
    }

    #[test]
    fn tombstone_record_roundtrip() {
        let r = TombstoneRecord {
            deleted_at: Hlc::new(1_000, 3),
            expires_at: Hlc::new(61_000, 0),
        };
        let bytes = r.encode();
        assert_eq!(bytes.len(), RECORD_BYTES);
        let back = TombstoneRecord::decode(&bytes).unwrap();
        assert_eq!(back, r);
    }

    #[test]
    fn tombstone_record_rejects_short_bytes() {
        assert!(TombstoneRecord::decode(&[0u8; 10]).is_err());
    }

    #[test]
    fn tombstone_key_tags_distinguish_kinds() {
        let v = vertex_tombstone_key(42);
        let e = edge_tombstone_key(1, "FRIEND", 2).unwrap();
        assert_eq!(v[0], KIND_VERTEX);
        assert_eq!(e[0], KIND_EDGE);
    }

    #[test]
    fn soft_delete_vertex_hides_live_but_keeps_mvcc() {
        let (_d, engine) = open();
        let v = vertex(1, "Person");
        let mut b = engine.batch();
        b.put_vertex_versioned(&v, Hlc::new(10, 0)).unwrap();
        engine.apply(b).unwrap();
        assert!(engine.get_vertex(1).unwrap().is_some());

        let ts = Hlc::new(20, 0);
        let rec = engine
            .soft_delete_vertex(1, ts, Duration::from_secs(60))
            .unwrap();
        assert_eq!(rec.deleted_at, ts);
        assert_eq!(rec.expires_at, Hlc::new(20 + 60_000, 0));

        // Live gone, tombstone registered, MVCC at-or-after ts is None.
        assert!(engine.get_vertex(1).unwrap().is_none());
        assert!(engine.tombstone_of_vertex(1).unwrap().is_some());
        assert!(engine
            .get_vertex_as_of(1, Hlc::new(25, 0))
            .unwrap()
            .is_none());
        // But MVCC at earlier ts still resolves.
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(15, 0))
                .unwrap()
                .unwrap(),
            v
        );
    }

    #[test]
    fn soft_delete_edge_hides_both_mirrors() {
        let (_d, engine) = open();
        let e = edge(1, 2, "FRIEND", 0.5);
        let mut b = engine.batch();
        b.put_edge_versioned(&e, Hlc::new(10, 0)).unwrap();
        engine.apply(b).unwrap();
        assert!(engine.get_edge(1, "FRIEND", 2).unwrap().is_some());

        engine
            .soft_delete_edge(1, "FRIEND", 2, Hlc::new(20, 0), Duration::from_secs(60))
            .unwrap();

        assert!(engine.get_edge(1, "FRIEND", 2).unwrap().is_none());
        assert!(engine.scan_out_edges(1).unwrap().is_empty());
        assert!(engine.scan_in_edges(2).unwrap().is_empty());
        assert!(engine.tombstone_of_edge(1, "FRIEND", 2).unwrap().is_some());
    }

    #[test]
    fn restore_vertex_replays_last_version() {
        let (_d, engine) = open();
        let v1 = vertex(1, "Person");
        let v2 = vertex(1, "Employee");
        let mut b = engine.batch();
        b.put_vertex_versioned(&v1, Hlc::new(10, 0)).unwrap();
        b.put_vertex_versioned(&v2, Hlc::new(20, 0)).unwrap();
        engine.apply(b).unwrap();

        engine
            .soft_delete_vertex(1, Hlc::new(30, 0), Duration::from_secs(60))
            .unwrap();
        assert!(engine.get_vertex(1).unwrap().is_none());

        let restored = engine
            .restore_vertex(1, Hlc::new(35, 0), Hlc::new(36, 0))
            .unwrap()
            .unwrap();
        assert_eq!(restored, v2);
        assert!(engine.get_vertex(1).unwrap().is_some());
        assert!(engine.tombstone_of_vertex(1).unwrap().is_none());
        // Newest MVCC version is the restore point.
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(36, 0))
                .unwrap()
                .unwrap(),
            v2
        );
    }

    #[test]
    fn restore_refuses_after_ttl_expiry() {
        let (_d, engine) = open();
        let v = vertex(1, "X");
        let mut b = engine.batch();
        b.put_vertex_versioned(&v, Hlc::new(10, 0)).unwrap();
        engine.apply(b).unwrap();
        engine
            .soft_delete_vertex(1, Hlc::new(20, 0), Duration::from_millis(100))
            .unwrap();
        // now = 25s > 20 + 0.1s
        let out = engine
            .restore_vertex(1, Hlc::new(25_000, 0), Hlc::new(26_000, 0))
            .unwrap();
        assert!(out.is_none());
        // Tombstone still present (purge is a separate step).
        assert!(engine.tombstone_of_vertex(1).unwrap().is_some());
    }

    #[test]
    fn restore_without_tombstone_returns_none() {
        let (_d, engine) = open();
        let out = engine
            .restore_vertex(42, Hlc::new(1_000, 0), Hlc::new(1_001, 0))
            .unwrap();
        assert!(out.is_none());
    }

    #[test]
    fn purge_expired_tombstones_drops_only_expired() {
        let (_d, engine) = open();

        let v1 = vertex(1, "A");
        let v2 = vertex(2, "B");
        let mut b = engine.batch();
        b.put_vertex_versioned(&v1, Hlc::new(10, 0)).unwrap();
        b.put_vertex_versioned(&v2, Hlc::new(10, 0)).unwrap();
        engine.apply(b).unwrap();

        engine
            .soft_delete_vertex(1, Hlc::new(20, 0), Duration::from_millis(50))
            .unwrap();
        engine
            .soft_delete_vertex(2, Hlc::new(20, 0), Duration::from_secs(3600))
            .unwrap();

        // now = 1s after delete, v1 expired (50 ms TTL), v2 still alive.
        let purged = engine.purge_expired_tombstones(Hlc::new(1_020, 0)).unwrap();
        assert_eq!(purged.len(), 1);
        assert_eq!(purged[0], TombstoneTarget::Vertex(1));
        assert!(engine.tombstone_of_vertex(1).unwrap().is_none());
        assert!(engine.tombstone_of_vertex(2).unwrap().is_some());
    }

    #[test]
    fn restore_edge_roundtrip() {
        let (_d, engine) = open();
        let e = edge(1, 2, "FRIEND", 0.5);
        let mut b = engine.batch();
        b.put_edge_versioned(&e, Hlc::new(10, 0)).unwrap();
        engine.apply(b).unwrap();
        engine
            .soft_delete_edge(1, "FRIEND", 2, Hlc::new(20, 0), Duration::from_secs(60))
            .unwrap();
        let restored = engine
            .restore_edge(1, "FRIEND", 2, Hlc::new(30, 0), Hlc::new(31, 0))
            .unwrap()
            .unwrap();
        assert_eq!(restored, e);
        assert!(engine.get_edge(1, "FRIEND", 2).unwrap().is_some());
        assert!(engine.tombstone_of_edge(1, "FRIEND", 2).unwrap().is_none());
    }

    #[test]
    fn predecessor_hlc_back_off_rules() {
        assert_eq!(predecessor_hlc(Hlc::new(10, 5)), Hlc::new(10, 4));
        assert_eq!(predecessor_hlc(Hlc::new(10, 0)), Hlc::new(9, u32::MAX));
        assert_eq!(predecessor_hlc(Hlc::ZERO), Hlc::ZERO);
    }

    #[test]
    fn tombstone_key_roundtrip_for_edge() {
        let k = edge_tombstone_key(1, "FRIEND", 2).unwrap();
        let decoded = decode_tombstone_key(&k).unwrap();
        match decoded {
            TombstoneTarget::Edge {
                from,
                edge_type,
                to,
            } => assert_eq!((from, edge_type.as_str(), to), (1, "FRIEND", 2)),
            TombstoneTarget::Vertex(id) => panic!("expected edge target, got vertex {id}"),
        }
    }
}
