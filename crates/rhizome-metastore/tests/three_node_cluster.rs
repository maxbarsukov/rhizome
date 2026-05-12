//! 3-node metastore cluster over real tonic transport. Verifies:
//! * leader election completes within 3 s (ADR-005 acceptance);
//! * `Propose(PutWait)` applied at one peer is readable at all peers;
//! * `AcquireLeader` CAS blocks a second holder;
//! * Watch delivers upserts to followers.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, GroupRouter, RaftConfig, RaftNode, RaftNodeHandle, RaftPeerPool,
    RaftTransportService,
};
use rhizome_metastore::codec::{wait_key, WaitSnapshot};
use rhizome_metastore::commands::CmdResult;
use rhizome_metastore::{
    service::MetastoreServiceState, state::MetastoreStateMachine, watch::WatchHub, Metrics,
    SharedSm, METASTORE_GROUP_ID,
};
use rhizome_proto::v1::command::Kind as ProtoKind;
use rhizome_proto::v1::metastore_service_client::MetastoreServiceClient;
use rhizome_proto::v1::metastore_service_server::MetastoreServiceServer;
use rhizome_proto::v1::{
    AcquireLeader, Command, MetaReadRequest, ProposeRequest, PutWait, WatchRequest,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::StreamExt;
use tonic::transport::{Channel, Server};

struct Node {
    id: u64,
    grpc_addr: String,
    _tempdir: tempfile::TempDir,
    raft_handle: Arc<RaftNodeHandle>,
}

async fn reserve_port() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

async fn spawn_node(id: u64, raft_addr: std::net::SocketAddr, peers: Vec<(u64, String)>) -> Node {
    let tempdir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(tempdir.path()).unwrap();
    let storage = BedrockRaftStorage::new(engine, METASTORE_GROUP_ID);

    let router = Arc::new(GroupRouter::new());
    let peer_pool = RaftPeerPool::new();
    for (pid, addr) in &peers {
        if *pid != id {
            peer_pool
                .register_peer(*pid, format!("http://{addr}"))
                .await;
        }
    }

    let watch = Arc::new(WatchHub::default());
    let metrics = Metrics::new();
    let sm = Arc::new(MetastoreStateMachine::new(
        Arc::clone(&watch),
        metrics.clone(),
    ));
    let shared = SharedSm(Arc::clone(&sm));

    let peer_ids: Vec<u64> = peers.iter().map(|(p, _)| *p).collect();
    let cfg = RaftConfig::cluster(id, METASTORE_GROUP_ID, peer_ids);

    let handle = Arc::new(
        RaftNode::spawn(cfg, storage, shared, peer_pool, Arc::clone(&router))
            .await
            .unwrap(),
    );

    // Raft transport server.
    let raft_listener = TcpListener::bind(raft_addr).await.unwrap();
    let raft_stream = TcpListenerStream::new(raft_listener);
    let transport = RaftTransportService::new(Arc::clone(&router)).into_server();
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(transport)
            .serve_with_incoming(raft_stream)
            .await;
    });

    // gRPC MetastoreService.
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    let grpc_stream = TcpListenerStream::new(grpc_listener);
    let peer_endpoints = peers
        .iter()
        .filter(|(pid, _)| *pid != id)
        .map(|(_, a)| format!("http://{a}"))
        .collect();
    let svc = MetastoreServiceState::new(
        Arc::clone(&handle),
        Arc::clone(&sm),
        Arc::clone(&watch),
        metrics,
        peer_endpoints,
    );
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(MetastoreServiceServer::new(svc))
            .serve_with_incoming(grpc_stream)
            .await;
    });

    Node {
        id,
        grpc_addr: format!("http://{grpc_addr}"),
        _tempdir: tempdir,
        raft_handle: handle,
    }
}

async fn client(addr: &str) -> MetastoreServiceClient<Channel> {
    for _ in 0..50 {
        if let Ok(c) = MetastoreServiceClient::connect(addr.to_string()).await {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("couldn't connect to {addr}");
}

async fn wait_for_leader(nodes: &[Node], deadline: Duration) -> u64 {
    let start = Instant::now();
    loop {
        for n in nodes {
            if let Ok(id) = n.raft_handle.leader_id().await {
                if id != 0 {
                    return id;
                }
            }
        }
        assert!(
            start.elapsed() < deadline,
            "no leader elected in {deadline:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn bring_up_three() -> Vec<Node> {
    let a = reserve_port().await;
    let b = reserve_port().await;
    let c = reserve_port().await;
    let peers = vec![
        (1u64, a.to_string()),
        (2u64, b.to_string()),
        (3u64, c.to_string()),
    ];
    let n1 = spawn_node(1, a, peers.clone()).await;
    let n2 = spawn_node(2, b, peers.clone()).await;
    let n3 = spawn_node(3, c, peers).await;
    vec![n1, n2, n3]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn leader_election_within_3s_and_propose_read_roundtrip() {
    let nodes = bring_up_three().await;
    let leader_id = wait_for_leader(&nodes, Duration::from_secs(3)).await;
    eprintln!("elected leader = {leader_id}");

    let leader_node = nodes.iter().find(|n| n.id == leader_id).unwrap();
    let mut cli = client(&leader_node.grpc_addr).await;

    let snap = WaitSnapshot {
        shard_id: 9,
        edges: vec![],
        costs: vec![],
        reported_at_ms: 1_000,
        expire_ms: 5_000,
    };
    let req = ProposeRequest {
        cmd: Some(Command {
            kind: Some(ProtoKind::PutWait(PutWait {
                shard_id: 9,
                snapshot_json: serde_json::to_vec(&snap).unwrap(),
            })),
        }),
    };
    let resp = cli.propose(req).await.unwrap().into_inner();
    assert!(resp.applied_index >= 1);

    // Read from each replica - all must eventually see the write.
    let start = Instant::now();
    let deadline = Duration::from_secs(2);
    loop {
        let mut seen = 0usize;
        for n in &nodes {
            let mut c = client(&n.grpc_addr).await;
            let r = c
                .read(MetaReadRequest {
                    key: wait_key(9),
                    linearizable: false,
                })
                .await
                .unwrap()
                .into_inner();
            if r.value.is_some() {
                seen += 1;
            }
        }
        if seen == nodes.len() {
            break;
        }
        assert!(
            start.elapsed() < deadline,
            "only {seen}/{} replicas saw write",
            nodes.len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn acquire_leader_cas_blocks_second_holder() {
    let nodes = bring_up_three().await;
    let leader_id = wait_for_leader(&nodes, Duration::from_secs(3)).await;
    let mut cli = client(&nodes.iter().find(|n| n.id == leader_id).unwrap().grpc_addr).await;

    let r1 = cli
        .propose(ProposeRequest {
            cmd: Some(Command {
                kind: Some(ProtoKind::AcquireLeader(AcquireLeader {
                    holder_id: 101,
                    now_ms: 1_000,
                    ttl_ms: 60_000,
                })),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    let res1: CmdResult = serde_json::from_slice(&r1.result).unwrap();
    assert!(matches!(res1, CmdResult::LeaderAcquired { .. }));

    let r2 = cli
        .propose(ProposeRequest {
            cmd: Some(Command {
                kind: Some(ProtoKind::AcquireLeader(AcquireLeader {
                    holder_id: 102,
                    now_ms: 2_000,
                    ttl_ms: 60_000,
                })),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    let res2: CmdResult = serde_json::from_slice(&r2.result).unwrap();
    assert!(matches!(res2, CmdResult::Rejected(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn watch_delivers_upserts_to_followers() {
    let nodes = bring_up_three().await;
    let leader_id = wait_for_leader(&nodes, Duration::from_secs(3)).await;

    let follower = nodes.iter().find(|n| n.id != leader_id).unwrap();
    let mut follower_cli = client(&follower.grpc_addr).await;
    let watch_stream = follower_cli
        .watch(WatchRequest {
            prefix: "/control/deadlock/wait/".into(),
            since_index: 0,
        })
        .await
        .unwrap()
        .into_inner();

    let leader = nodes.iter().find(|n| n.id == leader_id).unwrap();
    let mut leader_cli = client(&leader.grpc_addr).await;

    let snap = WaitSnapshot {
        shard_id: 42,
        edges: vec![],
        costs: vec![],
        reported_at_ms: 500,
        expire_ms: 5_500,
    };
    leader_cli
        .propose(ProposeRequest {
            cmd: Some(Command {
                kind: Some(ProtoKind::PutWait(PutWait {
                    shard_id: 42,
                    snapshot_json: serde_json::to_vec(&snap).unwrap(),
                })),
            }),
        })
        .await
        .unwrap();

    let mut stream = watch_stream;
    let ev = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("watch event")
        .expect("stream ok")
        .unwrap();
    assert_eq!(ev.key, wait_key(42));
}
