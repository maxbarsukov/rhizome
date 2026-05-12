//! `CF_LOCK` - the Percolator-style per-entity lock store.
//!
//! A lock is claimed by a transaction during the 2PC prepare phase
//! and removed on commit or abort. At most one live lock exists per
//! entity key (vertex or edge) - concurrent writers that find an
//! existing lock must either wait or abort. The coordinator picks one
//! key among the participants as the **primary**; its lock record is
//! the atomic decision point of the distributed commit. Secondaries
//! carry the primary's identity so a reader that encounters an
//! orphaned secondary lock can probe the primary (via [`CF_WRITE`]) to
//! learn the tx's fate.
//!
//! # Key layout (`CF_LOCK`)
//!
//! `[kind:1][entity_identity]` - identical to the tombstone codec for
//! operational simplicity.
//!
//! * `kind = 0x01` - vertex, identity = `[id:8]`
//! * `kind = 0x02` - edge, identity = `[from:8][et_len:2][et][to:8]`
//!
//! There is no timestamp component: an entity carries at most one live
//! lock at a time.
//!
//! # Value layout (`LockMeta`)
//!
//! Fixed-width head + variable-length primary key + fixed-width
//! middle + optional payload:
//!
//! ```text
//! [primary_shard:4 BE][primary_key_len:4 BE][primary_key: N bytes]
//! [start_ts:12 HLC BE][tx_id:8 BE][ttl_expires_ms:8 BE]
//! [op_tag:1][payload_len:4 BE][payload: P bytes]
//! ```
//!
//! * `op_tag = 0x01` - `Put` with `payload` = prost-encoded value
//!   (`Vertex` or `Edge` bytes, disambiguated by the lock key's kind
//!   prefix).
//! * `op_tag = 0x02` - `Delete`; `payload_len` MUST be 0.
//!
//! The payload lets a reader that finds an orphan lock on a
//! committed tx roll the write forward **without having to contact
//! the original coordinator for the pending value** - the pending
//! mutation is durably staged in the lock itself. This is a
//! deliberate departure from the split `CF_DATA` / `CF_LOCK` model in
//! the original Percolator paper (4.1): we carry "fat locks" with
//! the payload inline so reader-side recovery touches one CF instead
//! of two, at the cost of a larger lock row during the prepare
//! window. Sizes here are bounded by per-tx write-set cardinality, so
//! `CF_LOCK` never grows beyond the number of in-flight prewrites.
//!
//! Total: `33 + N + 4 + P` bytes where `N` is the primary key length
//! and `P` is the payload length (0 for `Delete`).
//!
//! [`CF_WRITE`]: crate::cf::CF_WRITE

use rocksdb::WriteBatch;

use crate::error::{BedrockError, Result};
use crate::keys;
use crate::mvcc::edge_identity_prefix;
use crate::BedrockEngine;
use rhizome_common::hlc::Hlc;

const KIND_VERTEX: u8 = 0x01;
const KIND_EDGE: u8 = 0x02;
const HLC_BYTES: usize = 12;
const OP_PUT: u8 = 0x01;
const OP_DELETE: u8 = 0x02;
const META_FIXED_TAIL: usize = HLC_BYTES + 8 + 8; // start_ts + tx_id + ttl_expires
const META_FIXED_HEAD: usize = 4 + 4; // primary_shard + primary_key_len
const META_PAYLOAD_HEAD: usize = 1 + 4; // op_tag + payload_len
const META_MIN: usize = META_FIXED_HEAD + META_FIXED_TAIL + META_PAYLOAD_HEAD;

/// Identifies which column family entry a lock/write record covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockKind {
    Vertex,
    Edge,
}

impl LockKind {
    #[must_use]
    pub const fn tag(self) -> u8 {
        match self {
            LockKind::Vertex => KIND_VERTEX,
            LockKind::Edge => KIND_EDGE,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            KIND_VERTEX => Ok(LockKind::Vertex),
            KIND_EDGE => Ok(LockKind::Edge),
            _ => Err(BedrockError::InvalidKey(format!(
                "unknown lock kind tag 0x{tag:02x}"
            ))),
        }
    }
}

/// Encode a vertex lock key `[0x01][id:8]`.
#[must_use]
pub fn vertex_lock_key(id: u64) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[0] = KIND_VERTEX;
    out[1..].copy_from_slice(&id.to_be_bytes());
    out
}

/// Encode an edge lock key `[0x02][from:8][et_len:2][et][to:8]`.
pub fn edge_lock_key(from: u64, edge_type: &str, to: u64) -> Result<Vec<u8>> {
    let identity = edge_identity_prefix(from, edge_type, to)?;
    let mut out = Vec::with_capacity(1 + identity.len());
    out.push(KIND_EDGE);
    out.extend_from_slice(&identity);
    Ok(out)
}

/// Decode the `(kind, identity)` split of a lock key.
pub fn decode_lock_key(bytes: &[u8]) -> Result<(LockKind, &[u8])> {
    let Some((&tag, rest)) = bytes.split_first() else {
        return Err(BedrockError::InvalidKey(
            "lock key must have a kind byte".into(),
        ));
    };
    let kind = LockKind::from_tag(tag)?;
    match kind {
        LockKind::Vertex => {
            if rest.len() != 8 {
                return Err(BedrockError::InvalidKey(format!(
                    "vertex lock identity must be 8 bytes, got {}",
                    rest.len()
                )));
            }
        }
        LockKind::Edge => {
            // Borrow the existing edge key decoder to validate shape.
            keys::decode_edge_key(rest)?;
        }
    }
    Ok((kind, rest))
}

/// The mutation a lock stages for a pending transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockOp {
    /// A put carrying the prost-encoded value (Vertex or Edge -
    /// disambiguated by the lock key's kind prefix).
    Put(Vec<u8>),
    /// A tombstone; on commit the companion MVCC row is written as
    /// a delete marker.
    Delete,
}

impl LockOp {
    #[must_use]
    pub const fn tag(&self) -> u8 {
        match self {
            LockOp::Put(_) => OP_PUT,
            LockOp::Delete => OP_DELETE,
        }
    }

    /// `true` for [`Put`](Self::Put). Convenience for callers that
    /// only need to distinguish live-value vs tombstone.
    #[must_use]
    pub const fn is_put(&self) -> bool {
        matches!(self, LockOp::Put(_))
    }

    #[must_use]
    pub fn payload(&self) -> &[u8] {
        match self {
            LockOp::Put(bytes) => bytes,
            LockOp::Delete => &[],
        }
    }
}

/// Record stored in `CF_LOCK` for an in-flight transaction. A reader
/// that finds a lock consults [`LockMeta::primary_shard`] and
/// [`LockMeta::primary_key`] to resolve the tx's outcome via a
/// companion `CF_WRITE` probe, and may replay [`LockMeta::op`] into
/// MVCC if the primary reports the tx committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockMeta {
    /// Shard that owns the primary lock record.
    pub primary_shard: u32,
    /// Canonical lock key (including the 1-byte kind prefix) of the
    /// primary participant. Empty slices are rejected on decode.
    pub primary_key: Vec<u8>,
    /// Timestamp assigned to the transaction on `begin`.
    pub start_ts: Hlc,
    /// Monotonic tx id within the originating coordinator; used for
    /// deadlock-detector bookkeeping.
    pub tx_id: u64,
    /// Wall-clock ms-since-epoch at which the lock auto-expires.
    /// A cleanup worker aborts or commit-forwards orphaned txs past
    /// this deadline. `0` means "no TTL" - valid only in tests.
    pub ttl_expires_ms: u64,
    /// The pending mutation staged under this lock. Roll-forward on
    /// orphan resolution replays it into MVCC at the commit ts
    /// learned from the primary.
    pub op: LockOp,
}

impl LockMeta {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let key_len = u32::try_from(self.primary_key.len()).unwrap_or(u32::MAX);
        let payload = self.op.payload();
        let payload_len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        let mut out = Vec::with_capacity(
            META_FIXED_HEAD
                + self.primary_key.len()
                + META_FIXED_TAIL
                + META_PAYLOAD_HEAD
                + payload.len(),
        );
        out.extend_from_slice(&self.primary_shard.to_be_bytes());
        out.extend_from_slice(&key_len.to_be_bytes());
        out.extend_from_slice(&self.primary_key);
        out.extend_from_slice(&self.start_ts.encode());
        out.extend_from_slice(&self.tx_id.to_be_bytes());
        out.extend_from_slice(&self.ttl_expires_ms.to_be_bytes());
        out.push(self.op.tag());
        out.extend_from_slice(&payload_len.to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < META_MIN {
            return Err(BedrockError::InvalidValue(format!(
                "lock meta too short ({} < {META_MIN})",
                bytes.len()
            )));
        }
        let primary_shard = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
        let key_len = u32::from_be_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let after_key = META_FIXED_HEAD + key_len;
        if bytes.len() < after_key + META_FIXED_TAIL + META_PAYLOAD_HEAD {
            return Err(BedrockError::InvalidValue(format!(
                "lock meta truncated: need at least {} bytes, got {}",
                after_key + META_FIXED_TAIL + META_PAYLOAD_HEAD,
                bytes.len()
            )));
        }
        let primary_key = bytes[META_FIXED_HEAD..after_key].to_vec();
        let ts_bytes: [u8; HLC_BYTES] = bytes[after_key..after_key + HLC_BYTES].try_into().unwrap();
        let start_ts = Hlc::decode(ts_bytes);
        let tx_id_off = after_key + HLC_BYTES;
        let tx_id = u64::from_be_bytes(bytes[tx_id_off..tx_id_off + 8].try_into().unwrap());
        let ttl_off = tx_id_off + 8;
        let ttl_expires_ms = u64::from_be_bytes(bytes[ttl_off..ttl_off + 8].try_into().unwrap());
        let op_tag_off = ttl_off + 8;
        let op_tag = bytes[op_tag_off];
        let payload_len_off = op_tag_off + 1;
        let payload_len = u32::from_be_bytes(
            bytes[payload_len_off..payload_len_off + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let payload_off = payload_len_off + 4;
        let expected = payload_off + payload_len;
        if bytes.len() != expected {
            return Err(BedrockError::InvalidValue(format!(
                "lock meta length mismatch: expected {expected}, got {}",
                bytes.len()
            )));
        }
        let op = match op_tag {
            OP_PUT => LockOp::Put(bytes[payload_off..expected].to_vec()),
            OP_DELETE => {
                if payload_len != 0 {
                    return Err(BedrockError::InvalidValue(format!(
                        "Delete op must carry zero-length payload, got {payload_len}"
                    )));
                }
                LockOp::Delete
            }
            other => {
                return Err(BedrockError::InvalidValue(format!(
                    "unknown lock op tag 0x{other:02x}"
                )));
            }
        };
        Ok(Self {
            primary_shard,
            primary_key,
            start_ts,
            tx_id,
            ttl_expires_ms,
            op,
        })
    }

    /// `true` if `now_ms` is past the TTL - orphaned lock, eligible
    /// for cleanup. A `ttl_expires_ms == 0` record is never expired.
    #[must_use]
    pub const fn is_expired(&self, now_ms: u64) -> bool {
        self.ttl_expires_ms != 0 && now_ms >= self.ttl_expires_ms
    }
}

impl BedrockEngine {
    /// Buffer a lock `put` into `batch`. The caller flushes the batch
    /// atomically with any other prepare-phase writes.
    pub fn buffer_lock_put(
        &self,
        batch: &mut WriteBatch,
        key: &[u8],
        meta: &LockMeta,
    ) -> Result<()> {
        decode_lock_key(key)?;
        batch.put_cf(self.cf_lock()?, key, meta.encode());
        Ok(())
    }

    /// Buffer a lock `delete` into `batch`. Idempotent - deleting a
    /// missing key is a no-op, matching `RocksDB` semantics.
    pub fn buffer_lock_delete(&self, batch: &mut WriteBatch, key: &[u8]) -> Result<()> {
        decode_lock_key(key)?;
        batch.delete_cf(self.cf_lock()?, key);
        Ok(())
    }

    /// Point-read the lock meta for `key`. Returns `Ok(None)` if there
    /// is no lock (the normal, uncontested case).
    pub fn get_lock(&self, key: &[u8]) -> Result<Option<LockMeta>> {
        decode_lock_key(key)?;
        match self.inner_db().get_cf(self.cf_lock()?, key)? {
            Some(bytes) => LockMeta::decode(&bytes).map(Some),
            None => Ok(None),
        }
    }

    /// `true` iff a lock record currently exists on `key`.
    pub fn has_lock(&self, key: &[u8]) -> Result<bool> {
        self.get_lock(key).map(|meta| meta.is_some())
    }

    /// Scan every lock currently in `CF_LOCK`. Cheap in the common
    /// case (no contention) and bounded by the prepare/commit window
    /// in steady state; the cleanup worker iterates here to find
    /// TTL-expired records.
    pub fn scan_all_locks(&self) -> Result<Vec<(Vec<u8>, LockMeta)>> {
        let cf = self.cf_lock()?;
        let mut out = Vec::new();
        for item in self
            .inner_db()
            .iterator_cf(cf, rocksdb::IteratorMode::Start)
        {
            let (k, v) = item?;
            let meta = LockMeta::decode(&v)?;
            out.push((k.to_vec(), meta));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn engine() -> (TempDir, BedrockEngine) {
        let dir = TempDir::new().unwrap();
        let e = BedrockEngine::open(dir.path()).unwrap();
        (dir, e)
    }

    fn sample_meta() -> LockMeta {
        LockMeta {
            primary_shard: 7,
            primary_key: vertex_lock_key(42).to_vec(),
            start_ts: Hlc::new(1_000, 3),
            tx_id: 99,
            ttl_expires_ms: 2_000,
            op: LockOp::Put(vec![0xAA, 0xBB, 0xCC]),
        }
    }

    #[test]
    fn vertex_lock_key_is_nine_bytes_with_kind_tag() {
        let k = vertex_lock_key(0xDEAD_BEEF);
        assert_eq!(k.len(), 9);
        assert_eq!(k[0], KIND_VERTEX);
    }

    #[test]
    fn edge_lock_key_starts_with_edge_tag() {
        let k = edge_lock_key(1, "KNOWS", 2).unwrap();
        assert_eq!(k[0], KIND_EDGE);
        // Rest is a valid edge identity - decode must succeed.
        let (kind, rest) = decode_lock_key(&k).unwrap();
        assert_eq!(kind, LockKind::Edge);
        let (from, et, to) = keys::decode_edge_key(rest).unwrap();
        assert_eq!((from, et.as_str(), to), (1, "KNOWS", 2));
    }

    #[test]
    fn decode_lock_key_rejects_unknown_kind() {
        assert!(decode_lock_key(&[0x09, 0, 0, 0, 0, 0, 0, 0, 0]).is_err());
    }

    #[test]
    fn decode_lock_key_rejects_short_vertex_identity() {
        assert!(decode_lock_key(&[KIND_VERTEX, 1, 2, 3]).is_err());
    }

    #[test]
    fn meta_encode_decode_roundtrip() {
        let meta = sample_meta();
        let bytes = meta.encode();
        assert_eq!(LockMeta::decode(&bytes).unwrap(), meta);
    }

    #[test]
    fn meta_decode_rejects_truncated_record() {
        let meta = sample_meta();
        let bytes = meta.encode();
        assert!(LockMeta::decode(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn meta_decode_rejects_declared_len_mismatch() {
        let mut bytes = sample_meta().encode();
        // Bump the declared primary_key_len by one without adding a
        // byte - decode must catch the disagreement.
        bytes[7] = bytes[7].wrapping_add(1);
        assert!(LockMeta::decode(&bytes).is_err());
    }

    #[test]
    fn meta_roundtrip_with_delete_op() {
        let mut meta = sample_meta();
        meta.op = LockOp::Delete;
        let bytes = meta.encode();
        let back = LockMeta::decode(&bytes).unwrap();
        assert_eq!(back, meta);
        assert!(!back.op.is_put());
        assert!(back.op.payload().is_empty());
    }

    #[test]
    fn meta_roundtrip_with_empty_put_payload() {
        let mut meta = sample_meta();
        meta.op = LockOp::Put(Vec::new());
        let bytes = meta.encode();
        let back = LockMeta::decode(&bytes).unwrap();
        assert_eq!(back, meta);
        assert!(back.op.is_put());
    }

    #[test]
    fn meta_decode_rejects_unknown_op_tag() {
        let mut bytes = sample_meta().encode();
        // op_tag byte sits right after [head + key + fixed_tail].
        let op_off = META_FIXED_HEAD + 9 + META_FIXED_TAIL;
        bytes[op_off] = 0xEE;
        let err = LockMeta::decode(&bytes).unwrap_err();
        assert!(matches!(err, BedrockError::InvalidValue(_)));
    }

    #[test]
    fn meta_decode_rejects_delete_with_payload() {
        // Build a Delete record manually with a non-empty payload and
        // confirm decode refuses it.
        let mut meta = sample_meta();
        meta.op = LockOp::Delete;
        let mut bytes = meta.encode();
        let op_off = META_FIXED_HEAD + 9 + META_FIXED_TAIL;
        // Append a stray payload byte and bump payload_len to 1.
        bytes[op_off + 4] = 1; // last byte of the 4-byte payload_len
        bytes.push(0xFF);
        let err = LockMeta::decode(&bytes).unwrap_err();
        assert!(matches!(err, BedrockError::InvalidValue(_)));
    }

    #[test]
    fn is_expired_respects_zero_ttl_sentinel() {
        let mut meta = sample_meta();
        meta.ttl_expires_ms = 0;
        assert!(!meta.is_expired(u64::MAX));
    }

    #[test]
    fn is_expired_triggers_after_deadline() {
        let meta = sample_meta();
        assert!(!meta.is_expired(1_999));
        assert!(meta.is_expired(2_000));
        assert!(meta.is_expired(5_000));
    }

    #[test]
    fn put_get_delete_roundtrip() {
        let (_d, e) = engine();
        let key = vertex_lock_key(7);
        assert!(!e.has_lock(&key).unwrap());

        let meta = sample_meta();
        let mut batch = WriteBatch::default();
        e.buffer_lock_put(&mut batch, &key, &meta).unwrap();
        e.inner_db().write(batch).unwrap();

        let got = e.get_lock(&key).unwrap().unwrap();
        assert_eq!(got, meta);
        assert!(e.has_lock(&key).unwrap());

        let mut batch = WriteBatch::default();
        e.buffer_lock_delete(&mut batch, &key).unwrap();
        e.inner_db().write(batch).unwrap();

        assert!(e.get_lock(&key).unwrap().is_none());
        assert!(!e.has_lock(&key).unwrap());
    }

    #[test]
    fn put_rejects_malformed_key() {
        let (_d, e) = engine();
        let mut batch = WriteBatch::default();
        assert!(e
            .buffer_lock_put(&mut batch, &[0x99, 0, 0], &sample_meta())
            .is_err());
    }

    #[test]
    fn scan_all_locks_enumerates_current_state() {
        let (_d, e) = engine();
        let mut batch = WriteBatch::default();
        for id in [1u64, 5, 10] {
            let key = vertex_lock_key(id);
            let mut meta = sample_meta();
            meta.tx_id = id;
            e.buffer_lock_put(&mut batch, &key, &meta).unwrap();
        }
        e.inner_db().write(batch).unwrap();

        let all = e.scan_all_locks().unwrap();
        assert_eq!(all.len(), 3);
        let tx_ids: Vec<u64> = all.iter().map(|(_, m)| m.tx_id).collect();
        // CF ordering is lexicographic on the key (kind | id BE).
        assert_eq!(tx_ids, vec![1, 5, 10]);
    }
}
