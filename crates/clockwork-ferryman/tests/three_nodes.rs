//! Three-node consensus + failover against a real tonic transport.
//!
//! Spins three nodes on ephemeral loopback ports, each with its own
//! bedrock store and state machine. A single raft group spans all
//! three. The tests exercise the distributed failover invariants:
//!
//! 1. A write proposed on the leader replicates and applies on every
//!    node (consensus).
//! 2. Killing the leader causes a new leader to be elected inside the
//!    two-second budget, and subsequent writes go through (failover).
//!
//! These tests are the acceptance bar for commit 6; snapshot-driven
//! catch-up (where a lagging follower gets a checkpoint shipped via
//! `InstallSnapshot`) is unit-tested separately in `tests/snapshot.rs`
//! and does not fire in the happy path here.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftNodeHandle,
    RaftPeerPool, RaftTransportService,
};
use prost::Message;
use rhizome_proto::v1::{op::Kind, Op, Vertex, WriteCommand};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

const GROUP_ID: u32 = 1;
const LEADER_WAIT: Duration = Duration::from_secs(3);
const APPLY_WAIT: Duration = Duration::from_secs(3);
const FAILOVER_BUDGET: Duration = Duration::from_secs(2);

struct NodeRig {
    id: u64,
    handle: RaftNodeHandle,
    engine: BedrockEngine,
    _dir: Arc<TempDir>,
    server_task: tokio::task::JoinHandle<()>,
}

impl NodeRig {
    // Graceful tonic shutdown would deadlock here: it waits for every
    // inbound bidi stream to close, but peers are still running and
    // holding their client ends open. Aborting is safe because the
    // raft handle has already been drained via its shutdown oneshot.
    async fn stop(self) {
        self.handle.shutdown().await;
        self.server_task.abort();
        let _ = self.server_task.await;
    }
}

async fn spawn_cluster(n: u64) -> Vec<NodeRig> {
    let cap = usize::try_from(n).unwrap();
    let dirs: Vec<Arc<TempDir>> = (0..cap)
        .map(|_| Arc::new(tempfile::tempdir().unwrap()))
        .collect();
    spawn_cluster_on_dirs(&dirs).await
}

/// Bring up one tonic-backed raft node per directory in `dirs`. Used
/// both by the fresh-start tests (where each `TempDir` is new) and by
/// the restart test (where the same dirs are passed in twice).
///
/// Ports are chosen fresh on every call - raft cares about node ids
/// and `ConfState`, not listener addresses, so the cluster resumes
/// cleanly even if every peer moved to a new port.
async fn spawn_cluster_on_dirs(dirs: &[Arc<TempDir>]) -> Vec<NodeRig> {
    let n = u64::try_from(dirs.len()).unwrap();
    let cap = dirs.len();

    // Bind every listener up front so each node can register every
    // peer's endpoint before it starts ticking. Binding the port is
    // enough for later `connect()` to succeed even if the server task
    // hasn't started accepting yet - the OS queues the connection.
    let mut bindings: Vec<(TcpListener, SocketAddr)> = Vec::with_capacity(cap);
    for _ in 0..cap {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        bindings.push((listener, addr));
    }

    let peer_ids: Vec<u64> = (1..=n).collect();
    let addrs: Vec<SocketAddr> = bindings.iter().map(|(_, a)| *a).collect();

    let mut rigs = Vec::with_capacity(cap);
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
            engine,
            _dir: dir,
            server_task,
        });
    }
    rigs
}

/// Returns the index of whichever node currently considers itself the
/// raft leader, or `None` if no node has converged within `budget`.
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

async fn wait_until<F: Fn() -> bool>(f: F, budget: Duration) -> bool {
    let deadline = Instant::now() + budget;
    loop {
        if f() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn put_vertex_cmd(id: u64, vertex_type: &str) -> Vec<u8> {
    let cmd = WriteCommand {
        ops: vec![Op {
            kind: Some(Kind::PutVertex(Vertex {
                id,
                vertex_type: vertex_type.into(),
                properties: vec![],
                embedding: None,
                updated_at: None,
            })),
        }],
        ..Default::default()
    };
    let mut buf = Vec::with_capacity(cmd.encoded_len());
    cmd.encode(&mut buf).unwrap();
    buf
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_reach_consensus() {
    let rigs = spawn_cluster(3).await;

    // Campaign on node 1 to short-circuit the random election timeout
    // and keep the happy-path test fast.
    rigs[0].handle.campaign().await.unwrap();

    let leader_idx = find_self_leader(&rigs, LEADER_WAIT)
        .await
        .expect("no leader elected");

    for i in 0u64..10 {
        let id = 100 + i;
        rigs[leader_idx]
            .handle
            .propose(put_vertex_cmd(id, "Person"))
            .await
            .unwrap();
    }

    for rig in &rigs {
        let ok = wait_until(
            || (100u64..110).all(|id| rig.engine.get_vertex(id).unwrap().is_some()),
            APPLY_WAIT,
        )
        .await;
        assert!(ok, "node {} never saw all ten entries", rig.id);
    }

    for rig in rigs {
        rig.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_restart_preserves_committed_state() {
    // Proves durability at cluster granularity: commit N entries,
    // shut down all three nodes, bring them back on the same data
    // dirs (fresh listener ports), and every engine still carries
    // the same rows. The only new raft work on restart is the
    // re-election; the previously-applied state sits in bedrock
    // already so no extra apply has to happen for the assertions.

    let dirs: Vec<Arc<TempDir>> = (0..3)
        .map(|_| Arc::new(tempfile::tempdir().unwrap()))
        .collect();

    {
        let rigs = spawn_cluster_on_dirs(&dirs).await;
        rigs[0].handle.campaign().await.unwrap();
        let leader_idx = find_self_leader(&rigs, LEADER_WAIT)
            .await
            .expect("no leader elected before restart");

        for i in 0u64..5 {
            rigs[leader_idx]
                .handle
                .propose(put_vertex_cmd(200 + i, "PreRestart"))
                .await
                .unwrap();
        }

        for rig in &rigs {
            let ok = wait_until(
                || (200u64..205).all(|id| rig.engine.get_vertex(id).unwrap().is_some()),
                APPLY_WAIT,
            )
            .await;
            assert!(ok, "pre-restart replication incomplete on node {}", rig.id);
        }

        for rig in rigs {
            rig.stop().await;
        }
    }

    // Every `BedrockEngine` owned by the first pass has been dropped
    // (RocksDB released its lock), so the reopen below is clean.
    let rigs = spawn_cluster_on_dirs(&dirs).await;
    rigs[0].handle.campaign().await.unwrap();
    let _post_leader = find_self_leader(&rigs, LEADER_WAIT)
        .await
        .expect("no leader after restart");

    // All five pre-restart vertices are still present on every node.
    for rig in &rigs {
        for id in 200u64..205 {
            assert!(
                rig.engine.get_vertex(id).unwrap().is_some(),
                "node {} lost vertex {id} across restart",
                rig.id
            );
        }
    }

    for rig in rigs {
        rig.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_elects_new_leader_within_budget() {
    let mut rigs = spawn_cluster(3).await;
    rigs[0].handle.campaign().await.unwrap();
    let leader_idx = find_self_leader(&rigs, LEADER_WAIT)
        .await
        .expect("no initial leader");
    let killed_id = rigs[leader_idx].id;

    // Prime the cluster: one entry everybody has applied. This makes
    // the post-failover replication check unambiguous.
    rigs[leader_idx]
        .handle
        .propose(put_vertex_cmd(1, "primed"))
        .await
        .unwrap();
    for rig in &rigs {
        let ok = wait_until(|| rig.engine.get_vertex(1).unwrap().is_some(), APPLY_WAIT).await;
        assert!(ok, "prime write never reached node {}", rig.id);
    }

    // Kill the leader: shutdown raft loop + tonic server. Survivors'
    // heartbeats to this peer will now fail, triggering election.
    let leader = rigs.remove(leader_idx);
    let failover_start = Instant::now();
    leader.stop().await;

    // Among the two survivors, one must declare itself leader inside
    // FAILOVER_BUDGET (the two-second ceiling for failover).
    let new_leader_idx = find_self_leader(&rigs, FAILOVER_BUDGET)
        .await
        .expect("no new leader within budget");
    let failover_elapsed = failover_start.elapsed();
    assert!(
        failover_elapsed < FAILOVER_BUDGET,
        "failover took {failover_elapsed:?}, budget {FAILOVER_BUDGET:?}",
    );
    assert_ne!(rigs[new_leader_idx].id, killed_id);

    // New leader accepts proposals and they replicate to the remaining follower.
    rigs[new_leader_idx]
        .handle
        .propose(put_vertex_cmd(2, "post-failover"))
        .await
        .unwrap();
    for rig in &rigs {
        let ok = wait_until(|| rig.engine.get_vertex(2).unwrap().is_some(), APPLY_WAIT).await;
        assert!(ok, "post-failover write never reached survivor {}", rig.id);
    }

    for rig in rigs {
        rig.stop().await;
    }
}
