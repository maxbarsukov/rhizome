//! Transaction manager for rhizome.
//!
//! Provides Snapshot Isolation and SSI over `bedrock` using MVCC:
//! every committed mutation lands in a versioned column family keyed
//! by `(entity_id, hlc)`, and readers pick the visible version with
//! `seek_for_prev(id, snapshot_ts)`. Commit paths that cross shards
//! go through Percolator 2PC ([`twopc`]); the lock resolver
//! (`bedrock::resolver` driven by `probe::PrimaryProbe`) handles
//! orphan locks, and the cleanup worker ([`cleanup`]) drives the
//! lock TTL.
//!
//! Modules:
//! * [`tx`] - `Transaction` with buffered ops, RYW reads, lock-aware
//!   path, and the SSI conflict-graph hook.
//! * [`manager`] - `TxManager` ties HLC clock + `TrueTime` oracle +
//!   conflict graph together, splits commit into prepare /
//!   finalise / cancel for the raft-bridged path.
//! * [`twopc`] - Percolator 2PC coordinator + participant.
//! * [`ssi`] - Cahill-Fekete-Rohm conflict graph.
//! * [`deadlock`] - local wait-graph + probe initiator.
//! * [`probe`] - network-aware `PrimaryProbe` for cross-shard
//!   orphan resolution.
//! * [`cleanup`] - TTL-driven Percolator lock cleanup.
//!
//! The MVCC codec lives in `bedrock::mvcc`; this crate re-exports
//! nothing from it - callers depend on `bedrock` directly.

pub mod cleanup;
pub mod deadlock;
pub mod deadlock_probe;
pub mod error;
pub mod hash;
pub mod manager;
pub mod probe;
pub mod ssi;
pub mod twopc;
pub mod tx;

pub use cleanup::{CleanupReport, LockCleanupWorker};
pub use deadlock::{
    CrossShardWait, CrossShardWaitSink, LocalWaitGraph, LockProbeOutcome, LockProbeOutcomeSink,
    TxCost, WaitEdge, WaitSnapshot,
};
pub use deadlock_probe::{
    pick_victim, DedupOutcome, ProbeDedup, TxCostSnapshot, DEFAULT_DEDUP_TTL_MS,
};
pub use error::{Result, TxError};
pub use hash::{coordinator_for, murmur3_x86_32};
pub use manager::TxManager;
pub use probe::{ChannelError, ChannelResult, ClassifyChannel, NetworkPrimaryProbe};
pub use ssi::{CommitDecision, ConflictGraph, IsolationLevel};
pub use twopc::{Coordinator, Participant, PrepareOutcome, ShardId};
pub use tx::{IntentKey, Transaction, TxId, TxState, WriteKind};
