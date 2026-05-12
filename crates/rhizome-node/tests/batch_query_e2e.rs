//! Batch query API - cross-crate integration
//! tests. Unlike the in-module service tests, these exercise the full
//! node stack (real raft single-node + real `BedrockEngine` + service
//! state) through the public `Rhizome` trait surface, as the gateway
//! would call it over gRPC. We deliberately do not open a tonic
//! transport - the semantics of interest (fan-out, per-item errors,
//! correlation by `id`, parallelism bounds) live in the service
//! layer, and wire-framing adds no useful signal.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use rhizome_common::time::{MockTrueTime, TrueTime};
use rhizome_node::config::{DEFAULT_IDEMPOTENCY_TTL_MS, DEFAULT_SOFT_DELETE_TTL_MS};
use rhizome_node::{Metrics, RhizomeServiceState, TxRegistry};
use rhizome_proto::v1::rhizome_server::Rhizome;
use rhizome_proto::v1::{
    batch_query_item, batch_query_item_result, BatchQueryItem, BatchQueryItemResult,
    BatchQueryRequest, CreateEdgeRequest, CreateVertexRequest, Direction, Edge, GetVertexRequest,
    TraverseRequest, VectorSearchRequest, Vertex,
};
use tempfile::TempDir;
use tonic::{Code, Request};
use transaxxxtion::{IsolationLevel, TxManager};

async fn node() -> (TempDir, RhizomeServiceState) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let storage = BedrockRaftStorage::new(engine.clone(), 0);
    let sm = BedrockStateMachine::new(engine.clone());
    let cfg = RaftConfig::single_node(1, 0);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();
    let tx_manager = Arc::new(TxManager::new(engine.clone()));
    let tx_registry = Arc::new(TxRegistry::new(tx_manager));
    // non-zero midpoint so SM apply takes the MVCC-versioned
    // branch and traversal can read through `scan_*_edges_at`.
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000_000, 0));
    (
        dir,
        RhizomeServiceState::new(
            engine,
            Arc::new(handle),
            Metrics::new(),
            tx_registry,
            IsolationLevel::Snapshot,
            truetime,
            DEFAULT_IDEMPOTENCY_TTL_MS,
            DEFAULT_SOFT_DELETE_TTL_MS,
            0,
        ),
    )
}

fn vertex(id: u64, ty: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: ty.into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

fn edge(from: u64, to: u64, ty: &str) -> Edge {
    Edge {
        from,
        to,
        edge_type: ty.into(),
        weight: 1.0,
        properties: vec![],
        updated_at: None,
    }
}

async fn put_vertex(s: &RhizomeServiceState, id: u64, ty: &str) {
    s.create_vertex(Request::new(CreateVertexRequest {
        vertex: Some(vertex(id, ty)),
        tx: None,
        idempotency_key: String::new(),
    }))
    .await
    .unwrap();
}

async fn put_edge(s: &RhizomeServiceState, from: u64, to: u64, ty: &str) {
    s.create_edge(Request::new(CreateEdgeRequest {
        edge: Some(edge(from, to, ty)),
        tx: None,
        idempotency_key: String::new(),
    }))
    .await
    .unwrap();
}

fn get_item(id: &str, vertex_id: u64) -> BatchQueryItem {
    BatchQueryItem {
        id: id.into(),
        query: Some(batch_query_item::Query::GetVertex(GetVertexRequest {
            id: vertex_id,
            tx: None,
            at_snapshot: false,
            as_of_hlc: None,
        })),
    }
}

fn traverse_item(id: &str, start: u64, depth: u32) -> BatchQueryItem {
    BatchQueryItem {
        id: id.into(),
        query: Some(batch_query_item::Query::Traverse(TraverseRequest {
            start,
            direction: Direction::Out as i32,
            max_depth: depth,
            edge_types: vec![],
            page_size: 0,
            vertex_predicate: None,
            edge_predicate: None,
            tx: None,
        })),
    }
}

fn by_id(resp: Vec<BatchQueryItemResult>) -> HashMap<String, BatchQueryItemResult> {
    resp.into_iter().map(|r| (r.id.clone(), r)).collect()
}

// -------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_round_trips_many_get_vertex_queries() {
    let (_d, s) = node().await;
    for id in 1u64..=16 {
        put_vertex(&s, id, "Person").await;
    }
    let queries = (1u64..=16)
        .map(|id| get_item(&format!("q{id}"), id))
        .collect();
    let resp = s
        .batch_query(Request::new(BatchQueryRequest {
            queries,
            max_parallelism: 4,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.results.len(), 16);
    let map = by_id(resp.results);
    for id in 1u64..=16 {
        let key = format!("q{id}");
        match &map[&key].result {
            Some(batch_query_item_result::Result::Vertex(v)) => {
                assert_eq!(v.vertex.as_ref().unwrap().id, id);
            }
            other => panic!("{key}: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_preserves_per_item_error_isolation_across_kinds() {
    let (_d, s) = node().await;
    put_vertex(&s, 1, "Person").await;

    let queries = vec![
        get_item("ok", 1),
        // Malformed oneof -> per-item error.
        BatchQueryItem {
            id: "no-query".into(),
            query: None,
        },
        // Missing vertex (expected None - not an error).
        get_item("missing", 999),
        // Bad vector search - no query -> InvalidArgument from executor.
        BatchQueryItem {
            id: "no-knn-query".into(),
            query: Some(batch_query_item::Query::VectorSearch(VectorSearchRequest {
                query: None,
                k: 1,
                vertex_type: String::new(),
            })),
        },
    ];
    let resp = s
        .batch_query(Request::new(BatchQueryRequest {
            queries,
            max_parallelism: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    let map = by_id(resp.results);

    assert!(matches!(
        map["ok"].result,
        Some(batch_query_item_result::Result::Vertex(_))
    ));
    match &map["no-query"].result {
        Some(batch_query_item_result::Result::Error(e)) => {
            assert_eq!(e.code, Code::InvalidArgument as i32);
        }
        other => panic!("no-query: {other:?}"),
    }
    match &map["missing"].result {
        Some(batch_query_item_result::Result::Vertex(v)) => assert!(v.vertex.is_none()),
        other => panic!("missing: {other:?}"),
    }
    match &map["no-knn-query"].result {
        Some(batch_query_item_result::Result::Error(e)) => {
            assert_eq!(e.code, Code::InvalidArgument as i32);
            assert!(e.message.contains("query"));
        }
        other => panic!("no-knn-query: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_traverse_collected_returns_neighbourhood() {
    let (_d, s) = node().await;
    // Chain: 1 -> 2 -> 3 ; plus 1 -> 4 fork.
    for id in 1u64..=4 {
        put_vertex(&s, id, "Person").await;
    }
    put_edge(&s, 1, 2, "KNOWS").await;
    put_edge(&s, 2, 3, "KNOWS").await;
    put_edge(&s, 1, 4, "LIKES").await;

    let resp = s
        .batch_query(Request::new(BatchQueryRequest {
            queries: vec![traverse_item("depth1", 1, 1), traverse_item("depth2", 1, 2)],
            max_parallelism: 2,
        }))
        .await
        .unwrap()
        .into_inner();
    let map = by_id(resp.results);

    match &map["depth1"].result {
        Some(batch_query_item_result::Result::Traverse(t)) => {
            let ids: std::collections::HashSet<u64> = t.vertices.iter().map(|v| v.id).collect();
            assert_eq!(ids, [2u64, 4].into_iter().collect());
        }
        other => panic!("depth1: {other:?}"),
    }
    match &map["depth2"].result {
        Some(batch_query_item_result::Result::Traverse(t)) => {
            let ids: std::collections::HashSet<u64> = t.vertices.iter().map(|v| v.id).collect();
            assert_eq!(ids, [2u64, 3, 4].into_iter().collect());
        }
        other => panic!("depth2: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_actually_runs_in_parallel() {
    // Soft-timing test: batch of N traversals over a chain of 32
    // vertices each. With parallelism=8 the batch should finish in
    // well under N * (per-traversal) - we set a generous upper
    // bound so the check survives CI noise but still catches the
    // "accidentally serialised" regression (which would be ~8x slower).
    let (_d, s) = node().await;
    for id in 1u64..=32 {
        put_vertex(&s, id, "Person").await;
    }
    for i in 1u64..32 {
        put_edge(&s, i, i + 1, "KNOWS").await;
    }

    // Individual baseline: one traverse of depth 31.
    let baseline_start = Instant::now();
    let _ = s
        .batch_query(Request::new(BatchQueryRequest {
            queries: vec![traverse_item("only", 1, 31)],
            max_parallelism: 1,
        }))
        .await
        .unwrap();
    let baseline = baseline_start.elapsed();

    // 8 identical items, parallelism = 8.
    let queries = (0..8)
        .map(|i| traverse_item(&format!("w{i}"), 1, 31))
        .collect();
    let parallel_start = Instant::now();
    let resp = s
        .batch_query(Request::new(BatchQueryRequest {
            queries,
            max_parallelism: 8,
        }))
        .await
        .unwrap()
        .into_inner();
    let parallel = parallel_start.elapsed();
    assert_eq!(resp.results.len(), 8);

    // Soft bound: parallel batch shouldn't take 8x the baseline.
    // 5x gives us plenty of headroom on slow CI without hiding a
    // serialisation regression.
    let ceiling = baseline.saturating_mul(5).max(Duration::from_millis(250));
    assert!(
        parallel <= ceiling,
        "batch was not running in parallel: baseline={baseline:?}, parallel={parallel:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_rejects_empty_and_oversized() {
    let (_d, s) = node().await;
    let empty = s
        .batch_query(Request::new(BatchQueryRequest {
            queries: vec![],
            max_parallelism: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(empty.code(), Code::InvalidArgument);

    // 65 items - one over the server-side max.
    let big: Vec<_> = (0..65)
        .map(|i| get_item(&format!("q{i}"), u64::try_from(i).unwrap() + 1))
        .collect();
    let too_big = s
        .batch_query(Request::new(BatchQueryRequest {
            queries: big,
            max_parallelism: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(too_big.code(), Code::InvalidArgument);
}
