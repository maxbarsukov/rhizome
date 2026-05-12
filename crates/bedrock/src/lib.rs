//! Bedrock: the graph-native storage engine behind rhizome.
//!
//! Built on top of `RocksDB` with a fixed set of column families:
//! vertices, out/in edge indexes, vector blobs, and raft log/meta.
//! This crate owns byte-level encoding (keys and prost values), an
//! atomic `GraphBatch` for writes including cascade-delete,
//! prefix-scan helpers over the edge mirrors, a linear-scan vector
//! KNN over `CF_VECTORS`, and `RocksDB` checkpoints for Raft
//! snapshots. HNSW replaces the linear KNN in a later commit without
//! changing the public API.

pub mod batch;
pub mod bulk;
pub mod cf;
pub mod engine;
pub mod error;
pub mod idempotency;
pub mod keys;
pub mod lock;
pub mod mvcc;
pub mod resolver;
pub mod snapshot;
pub mod soft_delete;
pub mod value;
pub mod write_col;

pub use batch::GraphBatch;
pub use bulk::BulkStats;
pub use engine::{BedrockEngine, UpsertResult};
pub use error::{BedrockError, Result};
pub use idempotency::{ClaimResult, IdempotencyRecord};
pub use lock::{LockKind, LockMeta, LockOp};
pub use mvcc::{MvccRetention, PruneReport};
pub use resolver::{
    abort_lock, commit_lock, LocalPrimaryProbe, LockResolver, PrimaryProbe, ResolveReport, TxStatus,
};
pub use soft_delete::{TombstoneRecord, TombstoneTarget};
pub use write_col::{WriteMeta, WriteOp};
