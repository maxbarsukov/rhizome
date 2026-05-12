//! End-to-end coverage for `RaftNodeHandle::propose_conf_change`.
//!
//! Spins up a real 2-node cluster over tonic, then exercises both
//! directions of voter-set membership:
//!
//! 1. `AddNode(3)` - the phantom voter is *not* actually brought
//!    up. The entry still commits because quorum of the old
//!    config `{1, 2}` is reachable, and applying it expands the
//!    locally-stored `ConfState`.
//! 2. `RemoveNode(3)` - with the new config `{1, 2, 3}` majority is
//!    2, nodes 1 and 2 agree, the entry commits and the voter set
//!    contracts back to `{1, 2}`.
//!
//! Bringing up a real node 3 that catches up via snapshot install is
//! covered by the autonomy-applier integration test; here we verify
//! the raft-side machinery - propose -> commit -> apply -> `ConfState`
//! persistence - without that extra moving part.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftNodeHandle,
    RaftPeerPool, RaftTransportService,
};
use raft::eraftpb::{ConfChange, ConfChangeType};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

const GROUP_ID: u32 = 42;
const LEADER_WAIT: Duration = Duration::from_secs(3);
const VOTERS_WAIT: Duration = Duration::from_secs(3);

struct NodeRig {
    id: u64,
    handle: RaftNodeHandle,
    _dir: Arc<TempDir>,
    server_task: tokio::task::JoinHandle<()>,
}

impl NodeRig {
    async fn stop(self) {
        self.handle.shutdown().await;
        self.server_task.abort();
        let _ = self.server_task.await;
    }
}

async fn spawn_two_node_cluster() -> Vec<NodeRig> {
    let dirs: Vec<Arc<TempDir>> = (0..2)
        .map(|_| Arc::new(tempfile::tempdir().unwrap()))
        .collect();

    let mut bindings: Vec<(TcpListener, SocketAddr)> = Vec::with_capacity(2);
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        bindings.push((listener, addr));
    }

    let peer_ids: Vec<u64> = vec![1, 2];
    let addrs: Vec<SocketAddr> = bindings.iter().map(|(_, a)| *a).collect();

    let mut rigs = Vec::with_capacity(2);
    for (i, (listener, _)) in bindings.into_iter().enumerate() {
        let id = u64::try_from(i).unwrap() + 1;
        let dir = dirs[i].clone();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let storage = BedrockRaftStorage::new(engine.clone(), GROUP_ID);
        let sm = BedrockStateMachine::new(engine.clone());
        let router = Arc::new(GroupRouter::new());
        let pool = RaftPeerPool::new();
        for (j, &peer_id) in peer_ids.iter().enumerate() {
            if peer_id == id {
                continue;
            }
            pool.register_peer(peer_id, format!("http://{}", addrs[j]))
                .await;
        }

        let service = RaftTransportService::new(router.clone()).into_server();
        let stream = TcpListenerStream::new(listener);
        let server_task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(service)
                .serve_with_incoming(stream)
                .await;
        });
        tokio::task::yield_now().await;

        let cfg = RaftConfig::cluster(id, GROUP_ID, peer_ids.clone());
        let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
            .await
            .unwrap();

        rigs.push(NodeRig {
            id,
            handle,
            _dir: dir,
            server_task,
        });
    }
    rigs
}

async fn find_self_leader(rigs: &[NodeRig], budget: Duration) -> Option<usize> {
    let deadline = Instant::now() + budget;
    loop {
        for (i, rig) in rigs.iter().enumerate() {
            if let Ok(lid) = rig.handle.leader_id().await {
                if lid == rig.id {
                    return Some(i);
                }
            }
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Poll every rig's `voters()` until each one reports a set equal to
/// `expected` (order-insensitive) or the budget expires.
async fn wait_for_voters(rigs: &[NodeRig], expected: &[u64], budget: Duration) -> bool {
    let mut expected_sorted = expected.to_vec();
    expected_sorted.sort_unstable();
    let deadline = Instant::now() + budget;
    loop {
        let mut all_match = true;
        for rig in rigs {
            let mut got = rig.handle.voters().await.unwrap_or_default();
            got.sort_unstable();
            if got != expected_sorted {
                all_match = false;
                break;
            }
        }
        if all_match {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conf_change_add_and_remove_voter_round_trip() {
    let rigs = spawn_two_node_cluster().await;

    rigs[0].handle.campaign().await.unwrap();
    let leader_idx = find_self_leader(&rigs, LEADER_WAIT)
        .await
        .expect("no leader elected");

    // Sanity: bootstrap voters are {1, 2} on both replicas before any
    // conf change runs.
    assert!(
        wait_for_voters(&rigs, &[1, 2], VOTERS_WAIT).await,
        "bootstrap ConfState not observed as [1, 2]"
    );

    // Add a phantom voter 3. Quorum of {1, 2} is 2 - both live
    // members ack, the entry commits, apply expands the voter set.
    let mut add = ConfChange::default();
    add.set_change_type(ConfChangeType::AddNode);
    add.set_node_id(3);
    rigs[leader_idx]
        .handle
        .propose_conf_change(add)
        .await
        .unwrap();
    assert!(
        wait_for_voters(&rigs, &[1, 2, 3], VOTERS_WAIT).await,
        "AddNode(3) never widened ConfState to [1, 2, 3]"
    );

    // Remove it again. Quorum of {1, 2, 3} is 2 - nodes 1 and 2 are
    // both live, so the RemoveNode entry still commits without node
    // 3 ever being reachable. After apply the voter set contracts.
    let mut remove = ConfChange::default();
    remove.set_change_type(ConfChangeType::RemoveNode);
    remove.set_node_id(3);
    rigs[leader_idx]
        .handle
        .propose_conf_change(remove)
        .await
        .unwrap();
    assert!(
        wait_for_voters(&rigs, &[1, 2], VOTERS_WAIT).await,
        "RemoveNode(3) never contracted ConfState back to [1, 2]"
    );

    for rig in rigs {
        rig.stop().await;
    }
}
