//! End-to-end verification of soft-delete + restore +
//! tombstone GC through `RhizomeServiceState -> raft -> state machine
//! -> bedrock`.
//!
//! Six properties:
//!
//! 1. **Soft delete is the default.** `DeleteVertex` without `purge`
//!    removes the live row, writes a tombstone, and `RestoreVertex`
//!    brings the vertex back inside the TTL window.
//! 2. **`purge = true` is hard.** A purged vertex cannot be restored.
//! 3. **Cascade soft-delete.** `DeleteVertex(cascade)` tombstones
//!    every incident edge with the same TTL - restoring the vertex
//!    plus restoring each edge fully recovers the subgraph.
//! 4. **Edge-level soft round trip.** `DeleteEdge` without `purge`
//!    is recoverable; `RestoreEdge` returns the original edge.
//! 5. **GC purges expired tombstones.** Spawning the real
//!    `spawn_tombstone_gc` against an engine with an already-expired
//!    tombstone removes it within the first tick and bumps the
//!    `tombstones_purged_total{kind=...}` family.
//! 6. **GC disabled at interval=0.** The factory returns `None`,
//!    matching the disable contract used by the other maintenance
//!    loops.
//!
//! These tests share the test harness shape from
//! `idempotency_wiring.rs` (single-node raft + `RhizomeServiceState`)
//! so the production wiring chain is exercised on every assertion.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use rhizome_common::hlc::Hlc;
use rhizome_common::time::{MockTrueTime, TrueTime};
use rhizome_node::config::{
    IdempotencyConfig, LockCleanupConfig, MvccRetentionConfig, NodeConfig, RaftCompactionConfig,
    SoftDeleteConfig, TrueTimeConfig, TrueTimeSource,
};
use rhizome_node::{spawn_tombstone_gc, Metrics, RhizomeServiceState, TxRegistry};
use rhizome_proto::v1::rhizome_server::Rhizome;
use rhizome_proto::v1::{
    CreateEdgeRequest, CreateVertexRequest, DeleteEdgeRequest, DeleteMode, DeleteVertexRequest,
    Edge, RestoreEdgeRequest, RestoreVertexRequest, Vertex,
};
use std::net::SocketAddr;
use tempfile::TempDir;
use tonic::Request;
use transaxxxtion::{IsolationLevel, TxManager};

const SHARD_GROUP_ID: u32 = 0;

fn vertex(id: u64, t: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: t.into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

fn edge(from: u64, to: u64, edge_type: &str) -> Edge {
    Edge {
        from,
        to,
        edge_type: edge_type.into(),
        properties: vec![],
        weight: 0.0,
        updated_at: None,
    }
}

/// Build a mock truetime that advances by 1 ms every `now()` call so
/// each `WriteCommand` stamps a strictly-monotonic `commit_at_ms`. The
/// soft-delete restore path needs the pre-tombstone MVCC version to
/// have a strictly earlier HLC than the tombstone itself - a fixed
/// mock would put both the create and delete at the same ts and
/// `restore_vertex`'s `seek_for_prev` would miss the pre-tombstone
/// row.
fn auto_advancing_truetime(seed_ms: u64) -> Arc<dyn TrueTime> {
    let mock = MockTrueTime::new(seed_ms, 0);
    mock.set_auto_advance(1);
    Arc::new(mock)
}

async fn state_with_truetime_and_ttl(
    truetime: Arc<dyn TrueTime>,
    soft_delete_ttl_ms: u64,
) -> (TempDir, BedrockEngine, RhizomeServiceState, Metrics) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();

    let storage = BedrockRaftStorage::new(engine.clone(), SHARD_GROUP_ID);
    let sm = BedrockStateMachine::new(engine.clone());
    let cfg = RaftConfig::single_node(1, SHARD_GROUP_ID);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let tx_manager = Arc::new(TxManager::new(engine.clone()));
    let tx_registry = Arc::new(TxRegistry::new(tx_manager));
    let state = RhizomeServiceState::new(
        engine.clone(),
        Arc::new(handle),
        metrics.clone(),
        tx_registry,
        IsolationLevel::Snapshot,
        truetime,
        // Long idempotency TTL - orthogonal to the soft-delete assertions.
        3_600_000,
        soft_delete_ttl_ms,
        0,
    );
    (dir, engine, state, metrics)
}

fn series_count(rendered: &str, name_prefix: &str) -> u64 {
    rendered
        .lines()
        .find(|l| l.starts_with(name_prefix))
        .and_then(|l| l.split_whitespace().next_back())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_vertex_is_soft_by_default_and_restorable() {
    let truetime = auto_advancing_truetime(1_000);
    let (_d, engine, state, _m) = state_with_truetime_and_ttl(truetime, 3_600_000).await;

    // Plant the vertex.
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    assert!(engine.get_vertex(1).unwrap().is_some());

    // Default delete (purge unset = false) should soft-delete.
    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 1,
            mode: DeleteMode::Cascade as i32,
            tx: None,
            idempotency_key: String::new(),
            purge: false,
        }))
        .await
        .unwrap();
    // Live row gone, tombstone present.
    assert!(engine.get_vertex(1).unwrap().is_none());
    assert!(engine.tombstone_of_vertex(1).unwrap().is_some());

    // Restore brings it back.
    let resp = state
        .restore_vertex(Request::new(RestoreVertexRequest {
            id: 1,
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let restored = resp.vertex.expect("vertex restored");
    assert_eq!(restored.id, 1);
    assert_eq!(restored.vertex_type, "Person");
    assert!(engine.get_vertex(1).unwrap().is_some());
    assert!(engine.tombstone_of_vertex(1).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_vertex_with_purge_is_hard_and_unrestorable() {
    let truetime = auto_advancing_truetime(1_000);
    let (_d, engine, state, _m) = state_with_truetime_and_ttl(truetime, 3_600_000).await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(2, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 2,
            mode: DeleteMode::Cascade as i32,
            tx: None,
            idempotency_key: String::new(),
            purge: true, // hard delete - bypass tombstone CF
        }))
        .await
        .unwrap();
    assert!(engine.get_vertex(2).unwrap().is_none());
    // No tombstone - restore must report empty.
    assert!(engine.tombstone_of_vertex(2).unwrap().is_none());

    let resp = state
        .restore_vertex(Request::new(RestoreVertexRequest {
            id: 2,
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.vertex.is_none(), "purge=true must not be restorable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cascade_soft_delete_tombstones_incident_edges() {
    // Soft cascade should tombstone the vertex AND every incident
    // edge with the same TTL window. RestoreVertex brings the
    // vertex back; RestoreEdge brings each edge back.
    let truetime = auto_advancing_truetime(1_000);
    let (_d, engine, state, _m) = state_with_truetime_and_ttl(truetime, 3_600_000).await;

    for id in [10u64, 11u64] {
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
    }
    state
        .create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(10, 11, "KNOWS")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 10,
            mode: DeleteMode::Cascade as i32,
            tx: None,
            idempotency_key: String::new(),
            purge: false,
        }))
        .await
        .unwrap();
    assert!(engine.tombstone_of_vertex(10).unwrap().is_some());
    assert!(
        engine.tombstone_of_edge(10, "KNOWS", 11).unwrap().is_some(),
        "cascade soft-delete must tombstone incident edges"
    );

    // Restore vertex first, then edge.
    state
        .restore_vertex(Request::new(RestoreVertexRequest {
            id: 10,
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    let restored_edge = state
        .restore_edge(Request::new(RestoreEdgeRequest {
            from: 10,
            to: 11,
            edge_type: "KNOWS".into(),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let edge_back = restored_edge.edge.expect("edge restored");
    assert_eq!(edge_back.from, 10);
    assert_eq!(edge_back.to, 11);
    assert_eq!(edge_back.edge_type, "KNOWS");
    assert!(engine.get_edge(10, "KNOWS", 11).unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_edge_soft_round_trip() {
    let truetime = auto_advancing_truetime(1_000);
    let (_d, engine, state, _m) = state_with_truetime_and_ttl(truetime, 3_600_000).await;

    for id in [100u64, 101u64] {
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
    }
    state
        .create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(100, 101, "FOLLOWS")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    state
        .delete_edge(Request::new(DeleteEdgeRequest {
            from: 100,
            to: 101,
            edge_type: "FOLLOWS".into(),
            tx: None,
            idempotency_key: String::new(),
            purge: false,
        }))
        .await
        .unwrap();
    assert!(engine.get_edge(100, "FOLLOWS", 101).unwrap().is_none());

    let resp = state
        .restore_edge(Request::new(RestoreEdgeRequest {
            from: 100,
            to: 101,
            edge_type: "FOLLOWS".into(),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let edge_back = resp.edge.expect("edge restored");
    assert_eq!(edge_back.from, 100);
    assert_eq!(edge_back.to, 101);
    assert!(engine.get_edge(100, "FOLLOWS", 101).unwrap().is_some());
}

fn cfg_with_tombstone_gc(gc_interval: u64, ttl_ms: u64) -> NodeConfig {
    NodeConfig {
        id: 1,
        data_dir: PathBuf::from("/tmp/rhizome-test"),
        client_addr: "127.0.0.1:7000".parse::<SocketAddr>().unwrap(),
        peer_addr: "127.0.0.1:7001".parse::<SocketAddr>().unwrap(),
        health_addr: "127.0.0.1:7003".parse::<SocketAddr>().unwrap(),
        advertise_client_addr: "127.0.0.1:7000".into(),
        advertise_peer_addr: "127.0.0.1:7001".into(),
        etcd: vec![],
        deadlock_orchestrator: None,
        default_isolation: IsolationLevel::Snapshot,
        truetime: TrueTimeConfig {
            source: TrueTimeSource::Mock,
            epsilon_ms: 0,
            ptp_device: PathBuf::from("/dev/ptp0"),
        },
        raft_compaction: RaftCompactionConfig {
            interval_secs: 0,
            retain_log_entries: 0,
        },
        mvcc_retention: MvccRetentionConfig {
            interval_secs: 0,
            max_age_ms: 0,
            min_versions_to_keep: 0,
        },
        idempotency: IdempotencyConfig {
            gc_interval_secs: 0,
            ttl_ms: 60_000,
        },
        soft_delete: SoftDeleteConfig {
            gc_interval_secs: gc_interval,
            ttl_ms,
        },
        lock_cleanup: LockCleanupConfig {
            interval_secs: 0,
            reconcile_on_boot: false,
        },
        tls: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gc_loop_purges_expired_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();

    // Plant a tombstone that will be expired by the time GC runs:
    // deleted_at = 100, TTL = 100ms -> expires_at = 200. Truetime
    // is fixed at 1 000 000 ms, so any check past now > 200 sees
    // the tombstone as expired.
    engine
        .soft_delete_vertex(99, Hlc::new(100, 0), Duration::from_millis(100))
        .unwrap();
    assert!(engine.tombstone_of_vertex(99).unwrap().is_some());

    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000_000, 0));
    let cfg = cfg_with_tombstone_gc(1, 100);
    let shutdown = spawn_tombstone_gc(&cfg, engine.clone(), truetime, metrics.clone())
        .expect("loop must spawn at gc_interval=1");

    let mut purged = 0u64;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let rendered = metrics.render();
        purged = series_count(
            &rendered,
            "rhizome_tombstones_purged_total{kind=\"Vertex\"}",
        );
        if purged >= 1 {
            break;
        }
    }
    assert_eq!(purged, 1, "GC didn't purge the expired vertex tombstone");
    assert!(
        engine.tombstone_of_vertex(99).unwrap().is_none(),
        "tombstone still present after GC"
    );

    let _ = shutdown.send(());
}

#[test]
fn gc_loop_disabled_when_interval_is_zero() {
    let cfg = cfg_with_tombstone_gc(0, 60_000);
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(0, 0));
    let metrics = Metrics::new();

    let shutdown = spawn_tombstone_gc(&cfg, engine, truetime, metrics);
    assert!(shutdown.is_none(), "gc_interval=0 must return None");
}
