//! End-to-end test for the autonomy applier.
//!
//! Brings up a real 2-node raft cluster over tonic (same scaffolding
//! as `clockwork-ferryman/tests/three_nodes.rs`), points an
//! [`AutonomyApplier`] at an `InMemoryRegistry`, and then mutates the
//! `ShardEntry` replica set. The assertion is that the applier
//! notices the diff, proposes a `ConfChange` on the leader, and the
//! committed change widens the raft `ConfState` on both live
//! replicas.
//!
//! Node 3 is *not* actually brought up - the `AddNode` proposal still
//! commits because quorum of `{1, 2}` is both live, and after apply
//! raft treats node 3 as a slow voter whose append messages just get
//! dropped at the transport. The goal here is to prove the
//! orchestrator -> registry -> `ConfChange` pipeline, not the catch-up
//! path (that belongs to the live-docker e2e bench).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftNodeHandle,
    RaftPeerPool, RaftTransportService,
};
use rhizome_node::{
    AutonomyApplier, AutonomyApplierConfig, InMemoryRegistry, NodeEntry, Registry, ShardEntry,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

const GROUP_ID: u32 = 0;
const LEADER_WAIT: Duration = Duration::from_secs(3);
const VOTERS_WAIT: Duration = Duration::from_secs(5);

struct NodeRig {
    id: u64,
    handle: Arc<RaftNodeHandle>,
    peer_pool: RaftPeerPool,
    _engine: BedrockEngine,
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

/// Bring up two raft-backed nodes. Returns the rigs and also seeds
/// `registry` with both `NodeEntry` rows so the applier can later
/// resolve peer addresses through the same registry it watches for
/// shard changes.
async fn spawn_two_node_cluster(registry: &InMemoryRegistry) -> Vec<NodeRig> {
    let dirs: Vec<Arc<TempDir>> = (0..2)
        .map(|_| Arc::new(tempfile::tempdir().unwrap()))
        .collect();

    let mut bindings: Vec<(TcpListener, SocketAddr)> = Vec::with_capacity(2);
    for _ in 0..2 {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        bindings.push((l, addr));
    }
    let peer_ids: Vec<u64> = vec![1, 2];
    let addrs: Vec<SocketAddr> = bindings.iter().map(|(_, a)| *a).collect();

    // Seed the node registry so the applier can look up peer addresses.
    for (i, addr) in addrs.iter().enumerate() {
        let id = u64::try_from(i).unwrap() + 1;
        let entry = NodeEntry {
            id,
            client_addr: addr.to_string(),
            peer_addr: addr.to_string(),
        };
        registry.register_node(&entry).await.unwrap();
    }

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
        let handle = Arc::new(
            RaftNode::spawn(cfg, storage, sm, pool.clone(), router)
                .await
                .unwrap(),
        );

        rigs.push(NodeRig {
            id,
            handle,
            peer_pool: pool,
            _engine: engine,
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

async fn wait_for_voters(rig: &NodeRig, expected: &[u64], budget: Duration) -> bool {
    let mut want = expected.to_vec();
    want.sort_unstable();
    let deadline = Instant::now() + budget;
    loop {
        let mut got = rig.handle.voters().await.unwrap_or_default();
        got.sort_unstable();
        if got == want {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applier_widens_voters_when_registry_adds_replica() {
    let registry = Arc::new(InMemoryRegistry::new());
    registry.put_shard(ShardEntry {
        id: 0,
        replicas: vec![1, 2],
        leader: Some(1),
    });

    let rigs = spawn_two_node_cluster(&registry).await;
    rigs[0].handle.campaign().await.unwrap();
    let leader_idx = find_self_leader(&rigs, LEADER_WAIT)
        .await
        .expect("no leader elected");
    assert_eq!(rigs[leader_idx].id, 1, "node 1 should win the campaign");

    // Register a phantom node 3 in the registry so the applier can
    // resolve its peer_addr when it decides to add it as a voter.
    // The address doesn't have to be live - raft will simply fail to
    // replicate to it until a real node 3 shows up.
    registry
        .register_node(&NodeEntry {
            id: 3,
            client_addr: "127.0.0.1:59998".into(),
            peer_addr: "127.0.0.1:59999".into(),
        })
        .await
        .unwrap();

    // Launch the applier against node 1 (the leader).
    let cfg = AutonomyApplierConfig {
        self_id: rigs[leader_idx].id,
        shard_id: 0,
        poll_interval: Duration::from_millis(50),
        tls_enabled: false,
    };
    let applier = AutonomyApplier::new(
        cfg,
        registry.clone(),
        rigs[leader_idx].handle.clone(),
        rigs[leader_idx].peer_pool.clone(),
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let applier_task = tokio::spawn(applier.run(shutdown_rx));

    // Trigger: the orchestrator decides node 3 is now a replica.
    registry.put_shard(ShardEntry {
        id: 0,
        replicas: vec![1, 2, 3],
        leader: Some(1),
    });

    // Applier should notice the diff, propose AddNode(3), and raft
    // should commit + apply it on both live replicas.
    assert!(
        wait_for_voters(&rigs[0], &[1, 2, 3], VOTERS_WAIT).await,
        "leader's ConfState never widened to [1, 2, 3]"
    );
    assert!(
        wait_for_voters(&rigs[1], &[1, 2, 3], VOTERS_WAIT).await,
        "follower's ConfState never widened to [1, 2, 3]"
    );

    // The applier should also have registered node 3's endpoint in
    // the leader's peer pool so raft can replicate to it.
    assert!(
        rigs[leader_idx]
            .peer_pool
            .registered_peers()
            .await
            .contains(&3),
        "applier did not register node 3's endpoint with the peer pool"
    );

    let _ = shutdown_tx.send(());
    let _ = applier_task.await;
    for rig in rigs {
        rig.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applier_contracts_voters_when_registry_removes_replica() {
    let registry = Arc::new(InMemoryRegistry::new());
    // Seed with an already-widened replica set. We'll let the applier
    // grow raft to match, then shrink it back.
    registry.put_shard(ShardEntry {
        id: 0,
        replicas: vec![1, 2],
        leader: Some(1),
    });
    let rigs = spawn_two_node_cluster(&registry).await;
    rigs[0].handle.campaign().await.unwrap();
    let leader_idx = find_self_leader(&rigs, LEADER_WAIT)
        .await
        .expect("no leader elected");

    registry
        .register_node(&NodeEntry {
            id: 3,
            client_addr: "127.0.0.1:59996".into(),
            peer_addr: "127.0.0.1:59997".into(),
        })
        .await
        .unwrap();

    let cfg = AutonomyApplierConfig {
        self_id: rigs[leader_idx].id,
        shard_id: 0,
        poll_interval: Duration::from_millis(50),
        tls_enabled: false,
    };
    let applier = AutonomyApplier::new(
        cfg,
        registry.clone(),
        rigs[leader_idx].handle.clone(),
        rigs[leader_idx].peer_pool.clone(),
    );
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let applier_task = tokio::spawn(applier.run(shutdown_rx));

    // Widen first.
    registry.put_shard(ShardEntry {
        id: 0,
        replicas: vec![1, 2, 3],
        leader: Some(1),
    });
    assert!(
        wait_for_voters(&rigs[0], &[1, 2, 3], VOTERS_WAIT).await,
        "preparation: AddNode(3) did not widen voters"
    );

    // Now shrink back.
    registry.put_shard(ShardEntry {
        id: 0,
        replicas: vec![1, 2],
        leader: Some(1),
    });
    assert!(
        wait_for_voters(&rigs[0], &[1, 2], VOTERS_WAIT).await,
        "leader's ConfState never contracted back to [1, 2]"
    );
    assert!(
        wait_for_voters(&rigs[1], &[1, 2], VOTERS_WAIT).await,
        "follower's ConfState never contracted back to [1, 2]"
    );

    let _ = shutdown_tx.send(());
    let _ = applier_task.await;
    for rig in rigs {
        rig.stop().await;
    }
}
