//! gRPC services this node exposes.
//!
//! * [`rhizome`] - `rhizome.v1.Rhizome`, the typed public API the
//!   gateway calls (`CreateVertex` / `GetVertex` / `Traverse` / ...).
//!   Translates each RPC into a `WriteCommand` proposed through raft
//!   (writes) or a direct bedrock read.
//! * [`shard`] - `rhizome.v1.ShardService`, the raw key/value surface
//!   used by peer nodes for cross-shard reads and by internal tooling.
//!   Values are `prost`-encoded `Vertex` / `Edge` records.
//! * `raft` (wired in `main.rs`) - `rhizome.v1.RaftTransport`,
//!   re-exported straight from `clockwork-ferryman`. There's no shim
//!   in this crate because that service already owns its wire
//!   behaviour end-to-end.

pub mod control;
pub mod deadlock;
pub mod rhizome;
pub mod shard;
pub mod tx;
