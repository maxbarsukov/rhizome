//! `rhizome-metastore` - replicated raft-backed metastore that holds
//! the orchestrator's control-plane state (ADR-005, ADR-007).
//!
//! This crate hosts an isolated raft group (group-id
//! `METASTORE_GROUP_ID = 0xFFFF_FFFF`) whose state machine is a
//! prefix-scan KV store over Bedrock's `CF_METASTORE`. It exposes
//! `MetastoreService` gRPC with `Propose / Read / ReadPrefix /
//! ReadIndex / Watch`. Clients (primarily the Kotlin orchestrator)
//! acquire leadership through a TTL'd lease (`AcquireLeader` /
//! `RenewLeader`), report per-shard wait snapshots (`PutWait`), and
//! record Abort fan-outs (`RecordAbort`) so that a failing-over
//! replica does not double-abort the same cycle.
//!
//! The state machine sits behind `clockwork-ferryman::RaftNode` and
//! reuses the same `BedrockRaftStorage` plumbing. Nothing in this
//! crate depends on `rhizome-node`: it is deliberately a sibling
//! binary so that orchestrator failures never cascade into the
//! data plane.

pub mod codec;
pub mod commands;
pub mod error;
pub mod metrics;
pub mod service;
pub mod state;
pub mod watch;

/// Raft-group id reserved for the metastore cluster. Any value far
/// above the data-plane shard ids is fine - we pick `u32::MAX` for
/// visual distinctness in logs and Prometheus labels.
pub const METASTORE_GROUP_ID: u32 = 0xFFFF_FFFF;

pub use commands::{Cmd, CmdError, CmdResult};
pub use error::{MetastoreError, Result};
pub use metrics::Metrics;
pub use service::MetastoreServiceState;
pub use state::{MetastoreStateMachine, SharedSm};
pub use watch::WatchHub;
