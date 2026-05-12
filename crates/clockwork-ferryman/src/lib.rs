//! Clockwork Ferryman - Raft consensus for rhizome.
//!
//! Wraps `raft-rs` (`TiKV`'s port of the etcd Raft) and wires its
//! `Storage` trait onto the `bedrock` column families `CF_RAFT_LOG`
//! and `CF_RAFT_META`. Higher layers (the node loop, gRPC transport,
//! state-machine bridge) are layered on top in subsequent commits.

pub mod bedrock_sm;
pub mod config;
pub mod error;
pub mod keys;
pub mod maintenance;
pub mod node;
pub mod router;
pub mod sm;
pub mod snapshot;
pub mod storage;
pub mod tls;
pub mod transport;

pub use bedrock::idempotency::ClaimResult;
pub use bedrock_sm::{BedrockStateMachine, IdempotencyObserver};
pub use config::RaftConfig;
pub use error::{ClockworkError, Result};
pub use maintenance::{spawn_raft_compaction_loop, CompactionObserver};
pub use node::{CompactReport, RaftNode, RaftNodeHandle};
pub use router::GroupRouter;
pub use sm::StateMachine;
pub use snapshot::{bundle_checkpoint_dir, SnapshotReceiver, DEFAULT_CHUNK_SIZE};
pub use storage::BedrockRaftStorage;
pub use tls::{TlsContext, TlsError, TlsMaterial};
pub use transport::{
    decode_raft_message, encode_raft_message, RaftInbox, RaftPeerPool, RaftTransportService,
};
