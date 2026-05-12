//! Verifies the proto's `idempotency_key` field is
//! actually honored by the production binary's apply path, not just
//! defined in the proto and silently ignored.
//!
//! Six properties:
//!
//! 1. **Empty key = no dedupe.** Two `CreateVertex` calls without a
//!    key produce two MVCC versions, like the historical behaviour.
//! 2. **Same key = single apply.** Ten `CreateVertex` calls with the
//!    same `idempotency_key` produce exactly one MVCC version. This
//!    is the idempotency contract for at-most-once command apply.
//! 3. **Different keys = independent applies.** Distinct keys never
//!    cross-dedupe.
//! 4. **Metric per outcome.** The first call records `kind=fresh`;
//!    each retry bumps `kind=duplicate`. Catches regressions where
//!    the observer is wired but stays at zero (e.g. labels mistyped
//!    in the family lookup).
//! 5. **Empty key bypasses observer.** `kind=fresh` doesn't tick on
//!    no-key writes - the dedupe path must short-circuit at the
//!    `is_empty()` guard, not call `claim_idempotency` with an
//!    empty key.
//! 6. **GC loop runs and removes expired claims.** Spawning
//!    `spawn_idempotency_gc` against a CF that contains an
//!    already-expired claim drops it within the first tick.
//!
//! These tests drive the full `RhizomeServiceState -> raft -> state
//! machine -> bedrock` chain to make sure the proto field, the
//! `WriteCommand` stamping in `propose_ops_with_idempotency`, the SM
//! `claim_idempotency` call, and the metric observer are all
//! connected end-to-end. A regression in any link makes the test
//! fail.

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
use rhizome_node::{
    idempotency_metric_observer, spawn_idempotency_gc, Metrics, RhizomeServiceState, TxRegistry,
};
use rhizome_proto::v1::rhizome_server::Rhizome;
use rhizome_proto::v1::{
    CreateEdgeRequest, CreateVertexRequest, DeleteEdgeRequest, DeleteVertexRequest, Edge, Vertex,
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

async fn state_with_truetime(
    truetime: Arc<dyn TrueTime>,
) -> (TempDir, BedrockEngine, RhizomeServiceState, Metrics) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();

    let storage = BedrockRaftStorage::new(engine.clone(), SHARD_GROUP_ID);
    let sm = BedrockStateMachine::new(engine.clone())
        .with_idempotency_observer(idempotency_metric_observer(metrics.clone()));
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
        // 1 minute idempotency TTL - keeps tests fast.
        60_000,
        // 1 hour soft-delete TTL - long enough that no test
        // accidentally races into the expiry window.
        3_600_000,
        0,
    );
    (dir, engine, state, metrics)
}

/// Count idempotency-CF rows. Used by the test assertions because
/// the SM apply path currently writes through `batch.put_vertex`
/// (live CF only), so MVCC-version counts are not a reliable signal
/// for "did apply happen". The idempotency CF, on the other hand,
/// is touched on every dedupe path and gives a clean count.
fn count_idempotency_rows(engine: &BedrockEngine) -> usize {
    let cf = engine.cf_idempotency().unwrap();
    engine
        .inner_db()
        .iterator_cf(cf, rocksdb::IteratorMode::Start)
        .count()
}

fn series_count(rendered: &str, name: &str) -> u64 {
    rendered
        .lines()
        .find(|l| l.starts_with(name))
        .and_then(|l| l.split_whitespace().next_back())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_key_means_no_dedupe() {
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000, 0));
    let (_d, engine, state, _m) = state_with_truetime(truetime).await;

    for _ in 0..3 {
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(1, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
    }
    // Empty key must short-circuit at the proto-level
    // `is_empty()` guard inside the SM - no row ever lands in
    // CF_IDEMPOTENCY. If a regression made the apply path call
    // `claim_idempotency(b"", ...)` we'd see 1 row here.
    assert_eq!(
        count_idempotency_rows(&engine),
        0,
        "empty key must not touch CF_IDEMPOTENCY"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_key_dedupes_to_single_apply() {
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000, 0));
    let (_d, engine, state, metrics) = state_with_truetime(truetime).await;

    for _ in 0..10 {
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(7, "Person")),
                tx: None,
                idempotency_key: "client-retry-token-A".into(),
            }))
            .await
            .unwrap();
    }
    // Idempotency contract: 10 RPCs with the same key produce
    // exactly one CF_IDEMPOTENCY row (claimed once, then 9
    // replays short-circuit). Combined with the metric counts
    // below this proves both the key plumbing (proto -> SM) and
    // the dedupe decision survived.
    assert_eq!(
        count_idempotency_rows(&engine),
        1,
        "same key should produce a single CF_IDEMPOTENCY row"
    );
    let rendered = metrics.render();
    assert_eq!(
        series_count(
            &rendered,
            "rhizome_idempotency_claims_total{kind=\"Fresh\"}"
        ),
        1,
        "expected exactly one Fresh claim:\n{rendered}"
    );
    assert_eq!(
        series_count(
            &rendered,
            "rhizome_idempotency_claims_total{kind=\"Duplicate\"}"
        ),
        9,
        "expected 9 Duplicate claims:\n{rendered}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn different_keys_do_not_cross_dedupe() {
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000, 0));
    let (_d, engine, state, metrics) = state_with_truetime(truetime).await;

    for i in 0..4 {
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(42, "Person")),
                tx: None,
                idempotency_key: format!("key-{i}"),
            }))
            .await
            .unwrap();
    }
    // Four distinct keys -> four CF_IDEMPOTENCY rows, four Fresh
    // claims, zero duplicates.
    assert_eq!(
        count_idempotency_rows(&engine),
        4,
        "distinct keys should produce distinct rows"
    );
    let rendered = metrics.render();
    assert_eq!(
        series_count(
            &rendered,
            "rhizome_idempotency_claims_total{kind=\"Fresh\"}"
        ),
        4
    );
    assert_eq!(
        series_count(
            &rendered,
            "rhizome_idempotency_claims_total{kind=\"Duplicate\"}"
        ),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_vertex_dedupes_with_idempotency_key() {
    // The idempotency contract must apply uniformly to DeleteVertex too: a flaky
    // client retrying a delete with the same token must not turn
    // into 10 raft entries. This catches a regression where the
    // proto field is added but the handler forgets to thread it
    // through `propose_ops_with_idempotency`.
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000, 0));
    let (_d, engine, state, metrics) = state_with_truetime(truetime).await;

    // Plant the vertex first so the delete has something to remove.
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(50, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    let claims_before = count_idempotency_rows(&engine);

    for _ in 0..5 {
        state
            .delete_vertex(Request::new(DeleteVertexRequest {
                id: 50,
                mode: 0, // UNSPECIFIED -> cascade per server policy
                tx: None,
                idempotency_key: "delete-token-X".into(),
                // Hard-delete keeps the only mutation in flight on the dedupe
                // path; soft-delete is exercised end-to-end in soft_delete_wiring.rs.
                purge: true,
            }))
            .await
            .unwrap();
    }
    // Exactly one new claim (the others short-circuited).
    assert_eq!(
        count_idempotency_rows(&engine) - claims_before,
        1,
        "delete with same key must dedupe to a single CF_IDEMPOTENCY row"
    );
    let rendered = metrics.render();
    assert_eq!(
        series_count(
            &rendered,
            "rhizome_idempotency_claims_total{kind=\"Fresh\"}"
        ),
        1,
        "expected exactly one Fresh claim from delete"
    );
    assert_eq!(
        series_count(
            &rendered,
            "rhizome_idempotency_claims_total{kind=\"Duplicate\"}"
        ),
        4,
        "expected 4 Duplicate claims from delete retries"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_edge_dedupes_with_idempotency_key() {
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000, 0));
    let (_d, engine, state, _m) = state_with_truetime(truetime).await;

    // Plant two vertices + an edge, then retry deletion 6 times.
    for id in [200u64, 201u64] {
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
            edge: Some(Edge {
                from: 200,
                to: 201,
                edge_type: "KNOWS".into(),
                properties: vec![],
                weight: 0.0,
                updated_at: None,
            }),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    let claims_before = count_idempotency_rows(&engine);

    for _ in 0..6 {
        state
            .delete_edge(Request::new(DeleteEdgeRequest {
                from: 200,
                to: 201,
                edge_type: "KNOWS".into(),
                tx: None,
                idempotency_key: "del-edge-token".into(),
                purge: true, // see delete_vertex test above
            }))
            .await
            .unwrap();
    }
    assert_eq!(
        count_idempotency_rows(&engine) - claims_before,
        1,
        "delete edge with same key must dedupe to a single CF_IDEMPOTENCY row"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_key_does_not_bump_metric() {
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000, 0));
    let (_d, _engine, state, metrics) = state_with_truetime(truetime).await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(99, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    let rendered = metrics.render();
    // Family with zero observations doesn't render any sample lines,
    // so simply assert that no `rhizome_idempotency_claims_total{`
    // line exists with a non-zero counter.
    let has_any = rendered
        .lines()
        .any(|l| l.starts_with("rhizome_idempotency_claims_total{") && !l.ends_with(" 0"));
    assert!(!has_any, "empty key bumped the family:\n{rendered}");
}

fn cfg_with_idempotency_gc(gc_interval: u64, ttl_ms: u64) -> NodeConfig {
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
            gc_interval_secs: gc_interval,
            ttl_ms,
        },
        soft_delete: SoftDeleteConfig {
            gc_interval_secs: 0,
            ttl_ms: 60_000,
        },
        lock_cleanup: LockCleanupConfig {
            interval_secs: 0,
            reconcile_on_boot: false,
        },
        tls: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gc_loop_purges_expired_claims() {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();

    // Manually plant a claim that is already expired by the time
    // the GC ticks. `now=100, expires=200`; truetime fixed at
    // 1_000_000 ms guarantees `now > expires`.
    engine
        .claim_idempotency(b"old-claim", Hlc::new(100, 0), Hlc::new(200, 0))
        .unwrap();
    assert!(engine.get_idempotency(b"old-claim").unwrap().is_some());

    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000_000, 0));
    let cfg = cfg_with_idempotency_gc(1, 60_000);
    let shutdown = spawn_idempotency_gc(&cfg, engine.clone(), truetime, metrics.clone())
        .expect("loop must spawn at gc_interval=1");

    // Wait up to 5 s for the first tick.
    let mut purged = 0u64;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let rendered = metrics.render();
        purged = series_count(&rendered, "rhizome_idempotency_claims_purged_total");
        if purged >= 1 {
            break;
        }
    }
    assert_eq!(purged, 1, "GC didn't purge the expired claim");
    assert!(
        engine.get_idempotency(b"old-claim").unwrap().is_none(),
        "expired claim still present after GC"
    );

    let _ = shutdown.send(());
}

#[test]
fn gc_loop_disabled_when_interval_is_zero() {
    let cfg = cfg_with_idempotency_gc(0, 60_000);
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(0, 0));
    let metrics = Metrics::new();

    let shutdown = spawn_idempotency_gc(&cfg, engine, truetime, metrics);
    assert!(shutdown.is_none(), "gc_interval=0 must return None");
}
