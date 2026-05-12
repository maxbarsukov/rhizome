//! Raft-group bootstrap from the cluster registry.
//!
//! At startup a node needs to know which other nodes belong to its
//! raft group and how to dial them. The registry (etcd in prod, an
//! in-memory fake in tests) already carries that information -
//! `NodeEntry.peer_addr` is the gRPC endpoint each node advertises
//! for `rhizome.v1.RaftTransport`. This module reads that list once
//! and turns it into the two inputs `RaftNode::spawn` needs:
//!
//!   * a `Vec<u64>` voter set (fed into `RaftConfig::cluster`);
//!   * a populated `RaftPeerPool` (each peer's `peer_addr` registered
//!     under its node id so the outbound `Step` stream can open
//!     lazily on first send).
//!
//! The bootstrap is a one-shot read; live membership changes ride on
//! the raft `ConfChange` path. A node that starts alone (registry
//! lists only itself) falls through to a single-voter group - same
//! shape as a single-node dev loop.

use clockwork_ferryman::RaftPeerPool;

use crate::error::Result;
use crate::registry::Registry;

/// Read the current node list from `registry`, register every other
/// node's `peer_addr` in `pool`, and return the sorted voter set for
/// the raft group (always including `self_id`).
///
/// Idempotent: safe to call repeatedly; `register_peer` overwrites the
/// previous endpoint for the same id.
pub async fn bootstrap_raft_peers<R: Registry + ?Sized>(
    registry: &R,
    self_id: u64,
    pool: &RaftPeerPool,
    tls_enabled: bool,
) -> Result<Vec<u64>> {
    let nodes = registry.list_nodes().await?;

    let mut voters: Vec<u64> = nodes.iter().map(|n| n.id).collect();
    // Registry may not yet list self (we register after bootstrap in
    // some orderings) - make sure the voter set contains us either way.
    if !voters.contains(&self_id) {
        voters.push(self_id);
    }
    voters.sort_unstable();
    voters.dedup();

    // - scheme must match server-side TLS state. tonic looks at
    // the URL scheme to decide whether to wrap the connection in TLS;
    // mismatch -> "h2 protocol error" on first AppendEntries.
    let scheme = if tls_enabled { "https" } else { "http" };

    for entry in nodes {
        if entry.id == self_id {
            continue;
        }
        let endpoint = format!("{scheme}://{}", entry.peer_addr);
        pool.register_peer(entry.id, endpoint).await;
    }

    Ok(voters)
}
