//! At-most-once command processing markers.
//!
//! Idempotency lives in its own column family `CF_IDEMPOTENCY`. The
//! key is opaque bytes picked by the caller (typically a UUID or a
//! `(tenant, request_id)` blob). The value is a fixed-width record
//! `[claimed_hlc:12][expires_hlc:12]` (24 bytes).
//!
//! # Semantics
//!
//! [`BedrockEngine::claim_idempotency`] is a check-and-set:
//!
//!   * If no record exists, write one and return [`ClaimResult::Claimed`].
//!   * If an unexpired record exists, return
//!     [`ClaimResult::AlreadyClaimed`] and do not touch the CF. The
//!     caller is expected to short-circuit its command as a replay.
//!   * If the existing record has expired (`now >= expires_at`),
//!     overwrite it and return [`ClaimResult::ExpiredReclaimed`]. The
//!     expired claim is considered forfeit; the fresh writer owns the
//!     key.
//!
//! # Concurrency
//!
//! The check-then-write is **not** atomic against racing writers at
//! the `RocksDB` layer. This is fine at the current architecture
//! tier because commands are serialised through Raft before they
//! reach Bedrock - only the state-machine apply thread ever calls
//! `claim_idempotency`. If a future layer exposes direct
//! Bedrock-bypassing-Raft writes, it will need an external lock
//! (or a proper pessimistic transaction) around the claim call.

use rocksdb::WriteBatch;

use rhizome_common::hlc::Hlc;

use crate::engine::BedrockEngine;
use crate::error::{BedrockError, Result};

const HLC_BYTES: usize = 12;
const RECORD_BYTES: usize = 2 * HLC_BYTES;

/// A persisted idempotency claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdempotencyRecord {
    pub claimed_at: Hlc,
    pub expires_at: Hlc,
}

impl IdempotencyRecord {
    /// `true` if `now >= expires_at`.
    #[must_use]
    pub fn is_expired(&self, now: Hlc) -> bool {
        now >= self.expires_at
    }

    fn encode(self) -> [u8; RECORD_BYTES] {
        let mut out = [0u8; RECORD_BYTES];
        out[0..HLC_BYTES].copy_from_slice(&self.claimed_at.encode());
        out[HLC_BYTES..].copy_from_slice(&self.expires_at.encode());
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != RECORD_BYTES {
            return Err(BedrockError::InvalidValue(format!(
                "idempotency record must be {RECORD_BYTES} bytes, got {}",
                bytes.len()
            )));
        }
        let claimed: [u8; HLC_BYTES] = bytes[0..HLC_BYTES].try_into().unwrap();
        let expires: [u8; HLC_BYTES] = bytes[HLC_BYTES..].try_into().unwrap();
        Ok(Self {
            claimed_at: Hlc::decode(claimed),
            expires_at: Hlc::decode(expires),
        })
    }
}

/// Outcome of a `claim_idempotency` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimResult {
    /// First time this key is seen - the write happened.
    Claimed,
    /// A prior claim is still valid; the caller is a replay.
    AlreadyClaimed(IdempotencyRecord),
    /// A prior claim existed but had expired; this call overwrote it.
    ExpiredReclaimed(IdempotencyRecord),
}

impl ClaimResult {
    /// `true` for both `Claimed` and `ExpiredReclaimed` - i.e. the
    /// caller now owns the key and should proceed with the command.
    #[must_use]
    pub fn is_fresh(&self) -> bool {
        matches!(self, Self::Claimed | Self::ExpiredReclaimed(_))
    }
}

impl BedrockEngine {
    /// Check-and-set an idempotency key. See [`ClaimResult`] for the
    /// three possible outcomes.
    ///
    /// `now` is used both as the `claimed_at` of the new record and as
    /// the comparison timestamp against any existing `expires_at`.
    pub fn claim_idempotency(&self, key: &[u8], now: Hlc, expires_at: Hlc) -> Result<ClaimResult> {
        let cf = self.cf_idempotency()?;
        let existing = self.inner_db().get_cf(cf, key)?;
        if let Some(bytes) = existing {
            let prior = IdempotencyRecord::decode(&bytes)?;
            if !prior.is_expired(now) {
                return Ok(ClaimResult::AlreadyClaimed(prior));
            }
            let fresh = IdempotencyRecord {
                claimed_at: now,
                expires_at,
            };
            self.inner_db().put_cf(cf, key, fresh.encode())?;
            return Ok(ClaimResult::ExpiredReclaimed(prior));
        }
        let fresh = IdempotencyRecord {
            claimed_at: now,
            expires_at,
        };
        self.inner_db().put_cf(cf, key, fresh.encode())?;
        Ok(ClaimResult::Claimed)
    }

    /// Read the idempotency record for `key` without modifying state.
    pub fn get_idempotency(&self, key: &[u8]) -> Result<Option<IdempotencyRecord>> {
        let cf = self.cf_idempotency()?;
        match self.inner_db().get_cf(cf, key)? {
            Some(bytes) => IdempotencyRecord::decode(&bytes).map(Some),
            None => Ok(None),
        }
    }

    /// Delete every idempotency row whose `expires_at <= now`. Returns
    /// the number of rows removed. Safe to call concurrently with
    /// claims - but a racing `claim_idempotency` may win the key back
    /// before or after the purge, which is the intended semantics.
    pub fn purge_expired_idempotency(&self, now: Hlc) -> Result<usize> {
        let cf = self.cf_idempotency()?;
        let mut batch = WriteBatch::default();
        let mut removed = 0usize;
        for item in self
            .inner_db()
            .iterator_cf(cf, rocksdb::IteratorMode::Start)
        {
            let (raw_k, raw_v) = item?;
            let record = IdempotencyRecord::decode(&raw_v)?;
            if record.is_expired(now) {
                batch.delete_cf(cf, raw_k);
                removed += 1;
            }
        }
        if removed > 0 {
            self.inner_db().write(batch)?;
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open() -> (tempfile::TempDir, BedrockEngine) {
        let d = tempfile::tempdir().unwrap();
        let e = BedrockEngine::open(d.path()).unwrap();
        (d, e)
    }

    #[test]
    fn record_roundtrip() {
        let r = IdempotencyRecord {
            claimed_at: Hlc::new(100, 3),
            expires_at: Hlc::new(200, 0),
        };
        let bytes = r.encode();
        assert_eq!(bytes.len(), RECORD_BYTES);
        assert_eq!(IdempotencyRecord::decode(&bytes).unwrap(), r);
    }

    #[test]
    fn record_rejects_short_bytes() {
        assert!(IdempotencyRecord::decode(&[0u8; 10]).is_err());
    }

    #[test]
    fn fresh_claim_returns_claimed() {
        let (_d, engine) = open();
        let res = engine
            .claim_idempotency(b"cmd-001", Hlc::new(100, 0), Hlc::new(200, 0))
            .unwrap();
        assert_eq!(res, ClaimResult::Claimed);
        let stored = engine.get_idempotency(b"cmd-001").unwrap().unwrap();
        assert_eq!(stored.claimed_at, Hlc::new(100, 0));
        assert_eq!(stored.expires_at, Hlc::new(200, 0));
    }

    #[test]
    fn duplicate_unexpired_claim_returns_already_claimed() {
        let (_d, engine) = open();
        let first = engine
            .claim_idempotency(b"cmd-002", Hlc::new(100, 0), Hlc::new(200, 0))
            .unwrap();
        assert!(first.is_fresh());
        let second = engine
            .claim_idempotency(b"cmd-002", Hlc::new(150, 0), Hlc::new(250, 0))
            .unwrap();
        match second {
            ClaimResult::AlreadyClaimed(r) => {
                assert_eq!(r.claimed_at, Hlc::new(100, 0));
                assert_eq!(r.expires_at, Hlc::new(200, 0));
            }
            other => panic!("expected AlreadyClaimed, got {other:?}"),
        }
        // Existing record is preserved.
        let stored = engine.get_idempotency(b"cmd-002").unwrap().unwrap();
        assert_eq!(stored.claimed_at, Hlc::new(100, 0));
    }

    #[test]
    fn expired_claim_is_overwritten() {
        let (_d, engine) = open();
        engine
            .claim_idempotency(b"cmd-003", Hlc::new(100, 0), Hlc::new(200, 0))
            .unwrap();
        // now = 300 > expires_at 200 -> expired.
        let res = engine
            .claim_idempotency(b"cmd-003", Hlc::new(300, 0), Hlc::new(400, 0))
            .unwrap();
        match res {
            ClaimResult::ExpiredReclaimed(prior) => {
                assert_eq!(prior.claimed_at, Hlc::new(100, 0));
            }
            other => panic!("expected ExpiredReclaimed, got {other:?}"),
        }
        let stored = engine.get_idempotency(b"cmd-003").unwrap().unwrap();
        assert_eq!(stored.claimed_at, Hlc::new(300, 0));
        assert_eq!(stored.expires_at, Hlc::new(400, 0));
    }

    #[test]
    fn purge_removes_expired_only() {
        let (_d, engine) = open();
        engine
            .claim_idempotency(b"old", Hlc::new(10, 0), Hlc::new(20, 0))
            .unwrap();
        engine
            .claim_idempotency(b"fresh", Hlc::new(10, 0), Hlc::new(1_000, 0))
            .unwrap();

        let removed = engine.purge_expired_idempotency(Hlc::new(100, 0)).unwrap();
        assert_eq!(removed, 1);
        assert!(engine.get_idempotency(b"old").unwrap().is_none());
        assert!(engine.get_idempotency(b"fresh").unwrap().is_some());
    }

    #[test]
    fn claim_result_is_fresh_covers_both_writing_outcomes() {
        assert!(ClaimResult::Claimed.is_fresh());
        let r = IdempotencyRecord {
            claimed_at: Hlc::ZERO,
            expires_at: Hlc::ZERO,
        };
        assert!(ClaimResult::ExpiredReclaimed(r).is_fresh());
        assert!(!ClaimResult::AlreadyClaimed(r).is_fresh());
    }

    #[test]
    fn distinct_keys_do_not_collide() {
        let (_d, engine) = open();
        engine
            .claim_idempotency(b"A", Hlc::new(1, 0), Hlc::new(2, 0))
            .unwrap();
        let res = engine
            .claim_idempotency(b"B", Hlc::new(1, 0), Hlc::new(2, 0))
            .unwrap();
        assert_eq!(res, ClaimResult::Claimed);
    }

    #[test]
    fn empty_key_works() {
        let (_d, engine) = open();
        let res = engine
            .claim_idempotency(b"", Hlc::new(1, 0), Hlc::new(2, 0))
            .unwrap();
        assert_eq!(res, ClaimResult::Claimed);
        assert!(engine.get_idempotency(b"").unwrap().is_some());
    }
}
