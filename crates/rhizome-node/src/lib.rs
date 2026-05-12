//! `rhizome-node` - the single-binary node that assembles every Rust
//! crate in the workspace into a running server:
//!
//! * [`bedrock`] provides the storage engine over `RocksDB`;
//! * [`clockwork_ferryman`] supplies Raft consensus and its gRPC
//!   transport service;
//! * [`transaxxxtion`] layers MVCC + snapshot isolation on top of
//!   `bedrock`;
//! * [`pathfinder_pete`] exposes the read-side query surface;
//! * `rhizome-node` itself owns process-level concerns: CLI parsing,
//!   config loading, health endpoints, etcd registration, and the
//!   gRPC `ShardService` that bridges outside callers into the tx /
//!   query stack.
//!
//! The binary deliberately stays thin - modules in this crate
//! orchestrate already-tested libraries rather than add new logic.
//! This keeps the process-level code easy to reason about and means
//! component tests in the library crates remain the source of truth
//! for correctness.
//!
//! Module contents land across several commits:
//!   * `cli` + `config` - CLI args and TOML loader (this commit);
//!   * `health` - axum `/live` + `/ready`;
//!   * `registry` - etcd node/shard registration (trait + impl);
//!   * `services::shard` - `ShardService` gRPC server;
//!   * `services::raft` - `RaftTransport` re-export for the main
//!     gRPC server;
//!   * `main.rs` - wiring.

pub mod autonomy_applier;
pub mod bootstrap;
pub mod cli;
pub mod config;
pub mod deadlock_reporter;
pub mod error;
pub mod health;
pub mod maintenance;
pub mod metrics;
pub mod probe_handler;
pub mod probe_initiator;
pub mod registry;
pub mod services;
pub mod transport;
pub mod truetime_factory;
pub mod tx_registry;

pub use autonomy_applier::{AutonomyApplier, AutonomyApplierConfig};
pub use deadlock_reporter::{
    DeadlockReporter, DeadlockReporterConfig, GrpcSink, ReportSink, DEFAULT_TICK,
};
pub use error::{NodeError, Result};
pub use health::Readiness;
pub use maintenance::{
    idempotency_metric_observer, spawn_idempotency_gc, spawn_lock_cleanup, spawn_mvcc_retention,
    spawn_raft_compaction, spawn_tombstone_gc,
};
pub use metrics::Metrics;
pub use probe_handler::{
    ProbeDispatch, ProbeHandler, ShardLocator, WaitGraphShardLocator, DEFAULT_PROBE_TTL,
    MAX_FANOUT_PER_PROBE,
};
pub use probe_initiator::{
    GrpcProbeDispatch, ProbeInitiator, RegistryShardResolver, ShardAddressResolver,
};
pub use registry::{EtcdRegistry, InMemoryRegistry, NodeEntry, Registry, ShardEntry};
pub use services::control::ControlServiceState;
pub use services::deadlock::DeadlockServiceState;
pub use services::rhizome::RhizomeServiceState;
pub use services::shard::ShardServiceState;
pub use services::tx::{TxServiceClassifyChannel, TxServiceState};
pub use truetime_factory::build_truetime;
pub use tx_registry::{TxRegistry, TxRegistryError, TxSessionHandle};
