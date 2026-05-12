//! `CF_WRITE` - the Percolator-style commit-record store.
//!
//! Every successful commit writes one `CF_WRITE` entry per touched
//! entity, keyed by the entity's lock key plus the tx's `commit_ts`.
//! The row records which `start_ts` the commit belongs to and whether
//! it was a put or a delete. Three consumers:
//!
//! 1. **Primary-commit decision point** - writing the primary's
//!    `CF_WRITE` row is the atomic moment a distributed tx becomes
//!    committed. Secondaries are reconciled afterwards, possibly
//!    asynchronously.
//! 2. **Orphan-lock resolution** - a reader that encounters a lock
//!    whose primary lives on another shard probes the primary's
//!    `CF_WRITE` at the lock's `start_ts`. Hit -> roll-forward the
//!    secondary commit; miss -> the tx is still live (wait) or dead
//!    (roll-back).
//! 3. **Inspection / replay** - the row set reconstructs the commit
//!    history independently of `mvcc_*` payloads, useful for
//!    cross-shard drift debugging.
//!
//! # Key layout
//!
//! `[kind:1][entity_identity][commit_ts:12]` - the lock key with a
//! trailing HLC so that `seek_for_prev((kind, identity, snapshot))`
//! returns the latest commit at or before the snapshot.
//!
//! # Value layout (`WriteMeta`)
//!
//! ```text
//! [op:1][start_ts:12 HLC BE]
//! ```
//!
//! * `op = 0x01` - Put (the companion MVCC row is a live value)
//! * `op = 0x02` - Delete (the companion MVCC row is a tombstone)
//!
//! Total: 13 bytes.

use rocksdb::WriteBatch;

use crate::error::{BedrockError, Result};
use crate::lock::decode_lock_key;
use crate::BedrockEngine;
use rhizome_common::hlc::Hlc;

const OP_PUT: u8 = 0x01;
const OP_DELETE: u8 = 0x02;
const HLC_BYTES: usize = 12;
const META_LEN: usize = 1 + HLC_BYTES;

/// What the companion MVCC row at `commit_ts` represents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOp {
    Put,
    Delete,
}

impl WriteOp {
    #[must_use]
    pub const fn tag(self) -> u8 {
        match self {
            WriteOp::Put => OP_PUT,
            WriteOp::Delete => OP_DELETE,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            OP_PUT => Ok(WriteOp::Put),
            OP_DELETE => Ok(WriteOp::Delete),
            _ => Err(BedrockError::InvalidValue(format!(
                "unknown write op tag 0x{tag:02x}"
            ))),
        }
    }
}

/// Value stored in `CF_WRITE`. `start_ts` pairs with an `mvcc_*` row
/// keyed by the same `(entity, start_ts)`; `op` tells readers whether
/// that companion is a live value or a tombstone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteMeta {
    pub op: WriteOp,
    pub start_ts: Hlc,
}

impl WriteMeta {
    #[must_use]
    pub fn encode(&self) -> [u8; META_LEN] {
        let mut out = [0u8; META_LEN];
        out[0] = self.op.tag();
        out[1..].copy_from_slice(&self.start_ts.encode());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != META_LEN {
            return Err(BedrockError::InvalidValue(format!(
                "write meta length mismatch: expected {META_LEN}, got {}",
                bytes.len()
            )));
        }
        let op = WriteOp::from_tag(bytes[0])?;
        let ts_bytes: [u8; HLC_BYTES] = bytes[1..].try_into().unwrap();
        Ok(Self {
            op,
            start_ts: Hlc::decode(ts_bytes),
        })
    }
}

/// Build a `CF_WRITE` key: `[lock_key][commit_ts:12]`.
///
/// `lock_key` must be a valid output of [`vertex_lock_key`] or
/// [`edge_lock_key`] - the encoding is validated to catch caller
/// mistakes (double kind-prefix, truncated identity, etc.).
///
/// [`vertex_lock_key`]: crate::lock::vertex_lock_key
/// [`edge_lock_key`]: crate::lock::edge_lock_key
pub fn write_key(lock_key: &[u8], commit_ts: Hlc) -> Result<Vec<u8>> {
    decode_lock_key(lock_key)?;
    let mut out = Vec::with_capacity(lock_key.len() + HLC_BYTES);
    out.extend_from_slice(lock_key);
    out.extend_from_slice(&commit_ts.encode());
    Ok(out)
}

/// Extract the trailing `commit_ts` from a `CF_WRITE` key.
pub fn decode_commit_ts(write_key_bytes: &[u8]) -> Result<Hlc> {
    if write_key_bytes.len() < HLC_BYTES + 1 {
        return Err(BedrockError::InvalidKey(format!(
            "write key too short ({}) to carry a commit_ts",
            write_key_bytes.len()
        )));
    }
    let off = write_key_bytes.len() - HLC_BYTES;
    // Validate the lock-key prefix - protects against seeking into
    // unrelated CFs or passing a raw `mvcc_*` key by mistake.
    decode_lock_key(&write_key_bytes[..off])?;
    let ts_bytes: [u8; HLC_BYTES] = write_key_bytes[off..].try_into().unwrap();
    Ok(Hlc::decode(ts_bytes))
}

impl BedrockEngine {
    /// Buffer a `CF_WRITE` put into `batch`. The caller commits the
    /// batch atomically along with the corresponding lock removal so
    /// readers never see a gap between "lock gone" and "commit
    /// record present".
    pub fn buffer_write_put(
        &self,
        batch: &mut WriteBatch,
        lock_key: &[u8],
        commit_ts: Hlc,
        meta: WriteMeta,
    ) -> Result<()> {
        let key = write_key(lock_key, commit_ts)?;
        batch.put_cf(self.cf_write()?, key, meta.encode());
        Ok(())
    }

    /// Point-read a specific commit record. Returns `Ok(None)` if no
    /// commit exists at exactly that `commit_ts`.
    pub fn get_write_exact(&self, lock_key: &[u8], commit_ts: Hlc) -> Result<Option<WriteMeta>> {
        let key = write_key(lock_key, commit_ts)?;
        match self.inner_db().get_cf(self.cf_write()?, key)? {
            Some(bytes) => WriteMeta::decode(&bytes).map(Some),
            None => Ok(None),
        }
    }

    /// Scan `CF_WRITE` forward from `(lock_key, start_ts)` looking for
    /// the commit record whose `WriteMeta.start_ts` equals the
    /// orphan's `start_ts`. This is the primary-probe that decides a
    /// secondary lock's fate: `Some((commit_ts, meta))` means the tx
    /// committed (roll forward), `None` means it aborted or never
    /// landed a primary commit (roll back).
    ///
    /// Bounded-cost in practice - Percolator always has `commit_ts >
    /// start_ts`, so seeking from `(lock_key, start_ts)` skips every
    /// commit from earlier versions of the entity. A pathological key
    /// with many commits at the same `start_ts` is impossible: `start_ts`
    /// uniquely identifies a tx in the primary's timeline.
    pub fn find_commit_for_start_ts(
        &self,
        lock_key: &[u8],
        start_ts: Hlc,
    ) -> Result<Option<(Hlc, WriteMeta)>> {
        decode_lock_key(lock_key)?;
        let cf = self.cf_write()?;
        let lower = write_key(lock_key, start_ts)?;
        let mut iter = self.inner_db().raw_iterator_cf(cf);
        iter.seek(&lower);
        while iter.valid() {
            let k = iter.key().unwrap();
            if !k.starts_with(lock_key) {
                break;
            }
            let meta = WriteMeta::decode(iter.value().unwrap())?;
            if meta.start_ts == start_ts {
                let commit_ts = decode_commit_ts(k)?;
                return Ok(Some((commit_ts, meta)));
            }
            iter.next();
        }
        Ok(None)
    }

    /// Find the latest commit record for `lock_key` at or before
    /// `snapshot_ts`. This is the reader's entry point for resolving
    /// an orphan-lock case: probe the primary's write column at the
    /// orphan's `start_ts`.
    pub fn get_write_as_of(
        &self,
        lock_key: &[u8],
        snapshot_ts: Hlc,
    ) -> Result<Option<(Hlc, WriteMeta)>> {
        decode_lock_key(lock_key)?;
        let cf = self.cf_write()?;
        let upper = write_key(lock_key, snapshot_ts)?;
        let mut iter = self.inner_db().raw_iterator_cf(cf);
        iter.seek_for_prev(&upper);
        if !iter.valid() {
            return Ok(None);
        }
        let k = iter.key().unwrap();
        if !k.starts_with(lock_key) {
            // `seek_for_prev` landed on a different entity - no commit
            // exists for ours at or before the snapshot.
            return Ok(None);
        }
        let ts = decode_commit_ts(k)?;
        let v = iter.value().unwrap();
        let meta = WriteMeta::decode(v)?;
        Ok(Some((ts, meta)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lock::{edge_lock_key, vertex_lock_key};
    use tempfile::TempDir;

    fn engine() -> (TempDir, BedrockEngine) {
        let dir = TempDir::new().unwrap();
        let e = BedrockEngine::open(dir.path()).unwrap();
        (dir, e)
    }

    #[test]
    fn meta_encode_decode_roundtrip_put_and_delete() {
        let put = WriteMeta {
            op: WriteOp::Put,
            start_ts: Hlc::new(1_234, 5),
        };
        let del = WriteMeta {
            op: WriteOp::Delete,
            start_ts: Hlc::new(6_789, 0),
        };
        assert_eq!(WriteMeta::decode(&put.encode()).unwrap(), put);
        assert_eq!(WriteMeta::decode(&del.encode()).unwrap(), del);
    }

    #[test]
    fn meta_decode_rejects_bad_op_tag() {
        let mut raw = [0u8; 13];
        raw[0] = 0x99;
        assert!(WriteMeta::decode(&raw).is_err());
    }

    #[test]
    fn meta_decode_rejects_wrong_length() {
        assert!(WriteMeta::decode(&[OP_PUT, 0, 0]).is_err());
    }

    #[test]
    fn write_key_embeds_lock_key_plus_ts() {
        let lk = vertex_lock_key(42);
        let ts = Hlc::new(1_000, 2);
        let wk = write_key(&lk, ts).unwrap();
        assert!(wk.starts_with(&lk));
        assert_eq!(decode_commit_ts(&wk).unwrap(), ts);
    }

    #[test]
    fn write_key_rejects_malformed_lock_key() {
        assert!(write_key(&[0x99, 0, 0, 0, 0, 0, 0, 0, 0], Hlc::ZERO).is_err());
    }

    #[test]
    fn decode_commit_ts_rejects_short_key() {
        assert!(decode_commit_ts(&[0u8; 5]).is_err());
    }

    #[test]
    fn put_and_get_exact_round_trip() {
        let (_d, e) = engine();
        let lk = vertex_lock_key(7);
        let ts = Hlc::new(100, 1);
        let meta = WriteMeta {
            op: WriteOp::Put,
            start_ts: Hlc::new(50, 0),
        };
        let mut batch = WriteBatch::default();
        e.buffer_write_put(&mut batch, &lk, ts, meta).unwrap();
        e.inner_db().write(batch).unwrap();
        assert_eq!(e.get_write_exact(&lk, ts).unwrap(), Some(meta));
        assert_eq!(e.get_write_exact(&lk, Hlc::new(99, 0)).unwrap(), None);
    }

    #[test]
    fn get_write_as_of_returns_latest_at_or_before() {
        let (_d, e) = engine();
        let lk = vertex_lock_key(7);
        let tss = [Hlc::new(100, 0), Hlc::new(200, 0), Hlc::new(300, 0)];
        let mut batch = WriteBatch::default();
        for ts in tss {
            e.buffer_write_put(
                &mut batch,
                &lk,
                ts,
                WriteMeta {
                    op: WriteOp::Put,
                    start_ts: Hlc::new(ts.physical - 5, 0),
                },
            )
            .unwrap();
        }
        e.inner_db().write(batch).unwrap();

        // Before any commit.
        assert_eq!(e.get_write_as_of(&lk, Hlc::new(99, 0)).unwrap(), None);
        // Exactly at each boundary.
        let (ts, meta) = e.get_write_as_of(&lk, Hlc::new(200, 0)).unwrap().unwrap();
        assert_eq!(ts, Hlc::new(200, 0));
        assert_eq!(meta.start_ts, Hlc::new(195, 0));
        // Between two commits - returns the earlier one.
        let (ts, _) = e.get_write_as_of(&lk, Hlc::new(250, 0)).unwrap().unwrap();
        assert_eq!(ts, Hlc::new(200, 0));
        // After the last - returns the last.
        let (ts, _) = e.get_write_as_of(&lk, Hlc::new(400, 0)).unwrap().unwrap();
        assert_eq!(ts, Hlc::new(300, 0));
    }

    #[test]
    fn find_commit_for_start_ts_locates_matching_tx() {
        let (_d, e) = engine();
        let lk = vertex_lock_key(42);
        // Two commits on the same entity with different start_ts.
        let commits = [
            (Hlc::new(110, 0), Hlc::new(100, 0), WriteOp::Put),
            (Hlc::new(220, 0), Hlc::new(200, 0), WriteOp::Delete),
        ];
        let mut b = WriteBatch::default();
        for (commit_ts, start_ts, op) in commits {
            e.buffer_write_put(&mut b, &lk, commit_ts, WriteMeta { op, start_ts })
                .unwrap();
        }
        e.inner_db().write(b).unwrap();

        // Hit on the first commit.
        let (c, m) = e
            .find_commit_for_start_ts(&lk, Hlc::new(100, 0))
            .unwrap()
            .unwrap();
        assert_eq!(c, Hlc::new(110, 0));
        assert_eq!(m.op, WriteOp::Put);
        // Hit on the second commit.
        let (c, m) = e
            .find_commit_for_start_ts(&lk, Hlc::new(200, 0))
            .unwrap()
            .unwrap();
        assert_eq!(c, Hlc::new(220, 0));
        assert_eq!(m.op, WriteOp::Delete);
        // Miss - no tx ever started at this ts.
        assert!(e
            .find_commit_for_start_ts(&lk, Hlc::new(999, 0))
            .unwrap()
            .is_none());
    }

    #[test]
    fn find_commit_for_start_ts_does_not_leak_across_entities() {
        let (_d, e) = engine();
        let lk_a = vertex_lock_key(1);
        let lk_b = vertex_lock_key(2);
        let mut b = WriteBatch::default();
        e.buffer_write_put(
            &mut b,
            &lk_a,
            Hlc::new(150, 0),
            WriteMeta {
                op: WriteOp::Put,
                start_ts: Hlc::new(100, 0),
            },
        )
        .unwrap();
        e.inner_db().write(b).unwrap();
        // Same start_ts on a different entity must not match.
        assert!(e
            .find_commit_for_start_ts(&lk_b, Hlc::new(100, 0))
            .unwrap()
            .is_none());
    }

    #[test]
    fn get_write_as_of_does_not_leak_across_entities() {
        let (_d, e) = engine();
        let lk_v = vertex_lock_key(1);
        let lk_e = edge_lock_key(1, "KNOWS", 2).unwrap();
        let mut batch = WriteBatch::default();
        e.buffer_write_put(
            &mut batch,
            &lk_v,
            Hlc::new(100, 0),
            WriteMeta {
                op: WriteOp::Put,
                start_ts: Hlc::new(90, 0),
            },
        )
        .unwrap();
        e.inner_db().write(batch).unwrap();

        // Probing the edge lock key at any snapshot must not pick up
        // the vertex commit, even though they share the first byte's
        // possible alphabetic neighbourhood.
        assert!(e
            .get_write_as_of(&lk_e, Hlc::new(200, 0))
            .unwrap()
            .is_none());
    }
}
