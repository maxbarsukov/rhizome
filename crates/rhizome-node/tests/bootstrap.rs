//! Verifies that a starting node discovers its raft peers from the
//! registry and populates `RaftPeerPool` with the endpoints - no
//! single-node hardcode.
//!
//! The registry is the in-memory fake (same trait as `EtcdRegistry`),
//! seeded with three `NodeEntry` rows. We call the bootstrap helper
//! as node 1 and assert:
//!   1. the returned voter set is `{1, 2, 3}` - i.e. self included
//!      and sorted;
//!   2. the peer pool learned endpoints for the other two peers so
//!      `RaftNode` can dial them when it needs to append entries.

use clockwork_ferryman::RaftPeerPool;
use rhizome_node::bootstrap::bootstrap_raft_peers;
use rhizome_node::registry::{InMemoryRegistry, NodeEntry, Registry};

fn addr(port: u16) -> String {
    format!("127.0.0.1:{port}")
}

fn node(id: u64) -> NodeEntry {
    NodeEntry {
        id,
        client_addr: addr(7000 + u16::try_from(id).unwrap()),
        peer_addr: addr(7100 + u16::try_from(id).unwrap()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bootstrap_builds_voter_set_and_registers_peers() {
    let reg = InMemoryRegistry::new();
    reg.register_node(&node(1)).await.unwrap();
    reg.register_node(&node(2)).await.unwrap();
    reg.register_node(&node(3)).await.unwrap();

    let pool = RaftPeerPool::new();
    let voters = bootstrap_raft_peers(&reg, 1, &pool, false).await.unwrap();

    assert_eq!(voters, vec![1, 2, 3], "voter set must include self");

    let mut peers = pool.registered_peers().await;
    peers.sort_unstable();
    assert_eq!(peers, vec![2, 3], "self is not an outbound peer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bootstrap_with_only_self_falls_through_to_singleton() {
    // Registry has only our own NodeEntry - this is the single-node
    // dev case. Voter set collapses to [self], peer pool stays empty.
    let reg = InMemoryRegistry::new();
    reg.register_node(&node(1)).await.unwrap();

    let pool = RaftPeerPool::new();
    let voters = bootstrap_raft_peers(&reg, 1, &pool, false).await.unwrap();

    assert_eq!(voters, vec![1]);
    assert!(pool.registered_peers().await.is_empty());
}
