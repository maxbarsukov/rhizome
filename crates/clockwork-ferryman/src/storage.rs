//! `raft::Storage` implementation backed by bedrock column families.
//!
//! Log entries live in `CF_RAFT_LOG` keyed by `[group:4][index:8]`
//! big-endian so the prefix scan over a single group returns entries
//! in ascending index order. `HardState`, `ConfState`, snapshot
//! metadata, and the post-compaction truncated-state marker all live
//! in `CF_RAFT_META` as per-group singletons (see `keys` module).
//!
//! Raft types (`Entry`, `HardState`, `ConfState`, `Snapshot`) are
//! serialised via the `protobuf` crate (raft-rs's `protobuf-codec`
//! feature); our internal `StoredTruncated` marker stays on prost
//! since it's defined locally and reuses workspace tooling.
//!
//! Mutation helpers (`append`, `set_hard_state`, `apply_snapshot`,
//! `compact`) are inherent methods on [`BedrockRaftStorage`]; the
//! `raft::Storage` trait impl is read-only by design.

use bedrock::keys as bkeys;
use bedrock::BedrockEngine;
use prost::Message as ProstMessage;
use protobuf::Message as PbMessage;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};
use rocksdb::{Direction, IteratorMode, WriteBatch};

use crate::error::{ClockworkError, Result};
use crate::keys as meta_keys;

const RAFT_LOG_KEY_LEN: usize = 12;

/// Single-shard raft log + meta persisted in bedrock.
///
/// Clone is cheap - the engine handle is `Arc`-shared and the storage
/// holds no other state. All reads go straight through to `RocksDB`;
/// there is no in-memory cache yet. Profiling may justify one later.
#[derive(Clone)]
pub struct BedrockRaftStorage {
    engine: BedrockEngine,
    group_id: u32,
}

impl BedrockRaftStorage {
    #[must_use]
    pub fn new(engine: BedrockEngine, group_id: u32) -> Self {
        Self { engine, group_id }
    }

    #[must_use]
    pub fn group_id(&self) -> u32 {
        self.group_id
    }

    // -------- Mutations ----------------------------------------------------

    /// Append entries to the log, overwriting any existing entries
    /// that conflict. `entries` must be sorted by index. If the first
    /// entry overlaps with the existing tail, the tail is truncated
    /// first so the log stays a simple sequence.
    pub fn append(&self, entries: &[Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let first = entries[0].index;
        let last_before = self.last_index_impl()?;
        let mut batch = WriteBatch::default();
        let log_cf = self.engine.cf_raft_log()?;

        if first <= last_before {
            for idx in first..=last_before {
                batch.delete_cf(log_cf, bkeys::raft_log_key(self.group_id, idx));
            }
        }
        for e in entries {
            let buf = e.write_to_bytes().map_err(ClockworkError::from)?;
            batch.put_cf(log_cf, bkeys::raft_log_key(self.group_id, e.index), buf);
        }
        self.engine
            .inner_db()
            .write(batch)
            .map_err(bedrock::BedrockError::from)?;
        Ok(())
    }

    pub fn set_hard_state(&self, hs: &HardState) -> Result<()> {
        self.write_pb_meta(&meta_keys::hard_state_key(self.group_id), hs)
    }

    pub fn set_conf_state(&self, cs: &ConfState) -> Result<()> {
        self.write_pb_meta(&meta_keys::conf_state_key(self.group_id), cs)
    }

    /// Install a snapshot: persist the snapshot blob, advance the
    /// truncated-state marker, and delete any log entries the
    /// snapshot now covers.
    pub fn apply_snapshot(&self, snapshot: &Snapshot) -> Result<()> {
        let meta = snapshot.get_metadata();
        let snap_index = meta.get_index();
        let snap_term = meta.get_term();

        self.write_pb_meta(&meta_keys::snapshot_key(self.group_id), snapshot)?;
        self.write_truncated(&TruncatedState {
            index: snap_index,
            term: snap_term,
        })?;
        if meta.has_conf_state() {
            self.set_conf_state(meta.get_conf_state())?;
        }

        let last = self.last_index_impl()?;
        let mut batch = WriteBatch::default();
        let log_cf = self.engine.cf_raft_log()?;
        for idx in 1..=last.min(snap_index) {
            batch.delete_cf(log_cf, bkeys::raft_log_key(self.group_id, idx));
        }
        self.engine
            .inner_db()
            .write(batch)
            .map_err(bedrock::BedrockError::from)?;
        Ok(())
    }

    /// Drop log entries up to and including `compact_index`. The term
    /// at `compact_index` must be known so that `term(compact_index)`
    /// keeps working - raft-rs depends on it.
    pub fn compact(&self, compact_index: u64) -> Result<()> {
        let first = self.first_index_impl()?;
        if compact_index < first {
            return Ok(());
        }
        let term = self.term_impl(compact_index).map_err(|e| match e {
            StorageError::Compacted => ClockworkError::InvalidState(format!(
                "compact_index {compact_index} already compacted",
            )),
            other => ClockworkError::InvalidState(other.to_string()),
        })?;

        self.write_truncated(&TruncatedState {
            index: compact_index,
            term,
        })?;

        let mut batch = WriteBatch::default();
        let log_cf = self.engine.cf_raft_log()?;
        for idx in first..=compact_index {
            batch.delete_cf(log_cf, bkeys::raft_log_key(self.group_id, idx));
        }
        self.engine
            .inner_db()
            .write(batch)
            .map_err(bedrock::BedrockError::from)?;
        Ok(())
    }

    // -------- Internal read helpers (shared with Storage impl) -------------

    fn read_hard_state(&self) -> Result<HardState> {
        self.read_pb_meta(&meta_keys::hard_state_key(self.group_id))
            .map(Option::unwrap_or_default)
    }

    fn read_conf_state(&self) -> Result<ConfState> {
        self.read_pb_meta(&meta_keys::conf_state_key(self.group_id))
            .map(Option::unwrap_or_default)
    }

    fn read_truncated(&self) -> Result<TruncatedState> {
        if let Some(bytes) = self.read_meta_bytes(&meta_keys::truncated_state_key(self.group_id))? {
            let stored = StoredTruncated::decode(bytes.as_slice())?;
            Ok(TruncatedState {
                index: stored.index,
                term: stored.term,
            })
        } else {
            Ok(TruncatedState::default())
        }
    }

    fn write_truncated(&self, t: &TruncatedState) -> Result<()> {
        let msg = StoredTruncated {
            index: t.index,
            term: t.term,
        };
        let mut buf = Vec::with_capacity(msg.encoded_len());
        msg.encode(&mut buf).map_err(ClockworkError::from)?;
        let cf = self.engine.cf_raft_meta()?;
        self.engine
            .inner_db()
            .put_cf(cf, meta_keys::truncated_state_key(self.group_id), buf)
            .map_err(bedrock::BedrockError::from)?;
        Ok(())
    }

    fn write_pb_meta<M: PbMessage>(&self, key: &[u8], msg: &M) -> Result<()> {
        let buf = msg.write_to_bytes().map_err(ClockworkError::from)?;
        let cf = self.engine.cf_raft_meta()?;
        self.engine
            .inner_db()
            .put_cf(cf, key, buf)
            .map_err(bedrock::BedrockError::from)?;
        Ok(())
    }

    fn read_pb_meta<M: PbMessage>(&self, key: &[u8]) -> Result<Option<M>> {
        if let Some(bytes) = self.read_meta_bytes(key)? {
            Ok(Some(
                M::parse_from_bytes(&bytes).map_err(ClockworkError::from)?,
            ))
        } else {
            Ok(None)
        }
    }

    fn read_meta_bytes(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let cf = self.engine.cf_raft_meta()?;
        Ok(self
            .engine
            .inner_db()
            .get_cf(cf, key)
            .map_err(bedrock::BedrockError::from)?)
    }

    /// Highest index currently present in the log; 0 if empty.
    fn last_index_impl(&self) -> Result<u64> {
        let log_cf = self.engine.cf_raft_log()?;
        let db = self.engine.inner_db();
        let mut iter = match self.group_id.checked_add(1) {
            Some(g) => {
                let upper = bkeys::raft_log_key(g, 0);
                db.iterator_cf(log_cf, IteratorMode::From(&upper, Direction::Reverse))
            }
            None => db.iterator_cf(log_cf, IteratorMode::End),
        };
        // For From(upper, Reverse), RocksDB positions *at or before* upper;
        // our upper is [next_group][0] which cannot be a real key, so the
        // first yielded row - if any - is strictly below it.
        loop {
            let Some(item) = iter.next() else {
                return Ok(0);
            };
            let (key, _) = item.map_err(bedrock::BedrockError::from)?;
            if key.len() != RAFT_LOG_KEY_LEN {
                continue;
            }
            let group = u32::from_be_bytes(key[0..4].try_into().unwrap());
            if group != self.group_id {
                return Ok(0);
            }
            let idx = u64::from_be_bytes(key[4..12].try_into().unwrap());
            return Ok(idx);
        }
    }

    /// Smallest index still available - one past the truncated index,
    /// or 1 on a fresh log.
    fn first_index_impl(&self) -> Result<u64> {
        Ok(self.read_truncated()?.index + 1)
    }

    fn term_impl(&self, idx: u64) -> std::result::Result<u64, StorageError> {
        let truncated = self.read_truncated().map_err(other_from)?;
        if idx == truncated.index {
            return Ok(truncated.term);
        }
        if idx < truncated.index {
            return Err(StorageError::Compacted);
        }
        let log_cf = self.engine.cf_raft_log().map_err(other_from)?;
        let key = bkeys::raft_log_key(self.group_id, idx);
        match self.engine.inner_db().get_cf(log_cf, key) {
            Ok(Some(bytes)) => {
                let e = Entry::parse_from_bytes(&bytes).map_err(other_from)?;
                Ok(e.term)
            }
            Ok(None) => Err(StorageError::Unavailable),
            Err(e) => Err(other_from(bedrock::BedrockError::from(e))),
        }
    }
}

// -------- Trait impl -------------------------------------------------------

impl Storage for BedrockRaftStorage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let hard_state = self.read_hard_state().map_err(store_from)?;
        let conf_state = self.read_conf_state().map_err(store_from)?;
        Ok(RaftState {
            hard_state,
            conf_state,
        })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let first = self.first_index_impl().map_err(store_from)?;
        if low < first {
            return Err(raft::Error::Store(StorageError::Compacted));
        }
        let last = self.last_index_impl().map_err(store_from)?;
        if high > last + 1 {
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        let max_size = max_size.into();
        let mut out: Vec<Entry> = Vec::new();
        let mut total: u64 = 0;
        for idx in low..high {
            let cf = self.engine.cf_raft_log().map_err(store_from)?;
            let key = bkeys::raft_log_key(self.group_id, idx);
            let bytes = self
                .engine
                .inner_db()
                .get_cf(cf, key)
                .map_err(|e| store_from(bedrock::BedrockError::from(e)))?
                .ok_or(raft::Error::Store(StorageError::Unavailable))?;
            let entry = Entry::parse_from_bytes(&bytes).map_err(store_from)?;
            let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if let Some(limit) = max_size {
                if !out.is_empty() && total.saturating_add(size) > limit {
                    break;
                }
            }
            total = total.saturating_add(size);
            out.push(entry);
        }
        Ok(out)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        self.term_impl(idx).map_err(raft::Error::Store)
    }

    fn first_index(&self) -> raft::Result<u64> {
        self.first_index_impl().map_err(store_from)
    }

    fn last_index(&self) -> raft::Result<u64> {
        let last = self.last_index_impl().map_err(store_from)?;
        if last == 0 {
            Ok(self.read_truncated().map_err(store_from)?.index)
        } else {
            Ok(last)
        }
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        let maybe: Option<Snapshot> = self
            .read_pb_meta(&meta_keys::snapshot_key(self.group_id))
            .map_err(store_from)?;
        match maybe {
            Some(snap) if snap.get_metadata().get_index() >= request_index => Ok(snap),
            _ => Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            )),
        }
    }
}

// -------- Small internal value types ---------------------------------------

#[derive(Default, Clone, Copy)]
struct TruncatedState {
    index: u64,
    term: u64,
}

/// On-disk form for the truncated-state marker - a tiny prost message
/// with stable field numbers. Defined inline rather than in our main
/// proto suite because it's clockwork-internal.
#[derive(Clone, PartialEq, ::prost::Message)]
struct StoredTruncated {
    #[prost(uint64, tag = "1")]
    pub index: u64,
    #[prost(uint64, tag = "2")]
    pub term: u64,
}

// -------- Error mapping helpers --------------------------------------------

/// Wrap any `Send + Sync + 'static` error in `StorageError::Other`.
fn other_from<E>(e: E) -> StorageError
where
    E: std::error::Error + Send + Sync + 'static,
{
    StorageError::Other(Box::new(e))
}

/// Same wrap, then promote to `raft::Error::Store` for Storage trait
/// method returns.
fn store_from<E>(e: E) -> raft::Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    raft::Error::Store(other_from(e))
}
