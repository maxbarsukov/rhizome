//! Verifies that the proto's
//! `Rhizome.TraversePaginated` and `Rhizome.KnnPaginated` RPCs
//! actually drive `pathfinder_pete::cursor` end-to-end through the
//! production handler - not silently dropped, not bypassed by
//! `Traverse` / `VectorSearch` - and that `TraversePaginated.tx`
//! is threaded through `TxRegistry::with_tx` for interactive
//! paginated reads.
//!
//! Seven properties:
//!
//! 1. **Traverse: full walk = page1 union page2 union page3.** Build a star
//!    1<->2..6, page through with `limit=2`. The union of vertices
//!    emitted across all pages must equal the full one-shot
//!    `Traverse` result, in the same visit order. `next_page_token`
//!    is empty exactly on the final page.
//! 2. **KNN: paged stream is the prefix of one-shot KNN.** Insert
//!    five embedded vertices, page with `limit=2`. The concatenated
//!    pages match the first 2*pages hits of a one-shot
//!    `VectorSearch` of the same query.
//! 3. **`limit=0` => `InvalidArgument`** for both RPCs. Library
//!    surfaces `PathError::InvalidQuery("limit must be > 0")`,
//!    handler must map that to gRPC `InvalidArgument`.
//! 4. **Wrong-kind cursor => `InvalidArgument`.** Feeding a KNN
//!    cursor to `TraversePaginated` (and vice versa) catches
//!    cursor-mistype regression.
//! 5. **Garbled `page_token` => `InvalidArgument`.** Catches the
//!    base64-decode error path explicitly.
//! 6. **Tx-bound paginated walk pins reads to `start_ts` across
//!    pages**. Reader's `TraversePaginated(tx=h)` sees
//!    the pre-write snapshot of vertex 2 on every page, while a
//!    live paginated walk on the same engine sees the writer's
//!    update. Proves slot-mutex is held across pages, not just
//!    page 1 (interactive mode, not ephemeral begin/abort).
//! 7. **Unknown `tx_id` => `NotFound`** (not silent fall-through
//!    to ephemeral path). Regression guard for.

use std::sync::Arc;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use pathfinder_pete::cursor::Cursor;
use rhizome_common::hlc::Hlc;
use rhizome_common::time::{MockTrueTime, NtpTrueTime, TrueTime};
use rhizome_node::config::DEFAULT_SOFT_DELETE_TTL_MS;
use rhizome_node::{Metrics, RhizomeServiceState, TxRegistry};
use rhizome_proto::v1::rhizome_server::Rhizome;
use rhizome_proto::v1::{
    BeginTxRequest, CreateEdgeRequest, CreateVertexRequest, Direction, Edge, Hlc as ProtoHlc,
    IsolationLevel as ProtoIsolationLevel, KnnPaginatedRequest, TraversePaginatedRequest,
    TraverseRequest, TxHandle, VectorSearchRequest, VectorValue, Vertex,
};
use tempfile::TempDir;
use tokio_stream::StreamExt as _;
use tonic::{Code, Request};
use transaxxxtion::{IsolationLevel, TxManager};

const SHARD_GROUP_ID: u32 = 0;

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
        properties: vec![],
        updated_at: None,
        weight: 0.0,
    }
}

fn auto_advancing_truetime(seed_ms: u64) -> Arc<dyn TrueTime> {
    let mock = MockTrueTime::new(seed_ms, 0);
    mock.set_auto_advance(1);
    Arc::new(mock)
}

async fn fresh_state() -> (TempDir, BedrockEngine, RhizomeServiceState) {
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
        metrics,
        tx_registry,
        IsolationLevel::Snapshot,
        auto_advancing_truetime(1_000),
        3_600_000,
        DEFAULT_SOFT_DELETE_TTL_MS,
        0,
    );
    (dir, engine, state)
}

/// Star: 1 -> 2,3,4,5,6 over `KNOWS`. Returns nothing - the test only
/// needs to know neighbour ids exist (2..=6), order is BFS-deterministic.
async fn build_star(state: &RhizomeServiceState) {
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    for id in 2u64..=6 {
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        state
            .create_edge(Request::new(CreateEdgeRequest {
                edge: Some(edge(1, id, "KNOWS")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
    }
}

fn star_traverse() -> TraverseRequest {
    TraverseRequest {
        start: 1,
        direction: Direction::Out as i32,
        max_depth: 1,
        edge_types: vec![],
        page_size: 0,
        vertex_predicate: None,
        edge_predicate: None,
        tx: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn traverse_paginated_full_walk_equals_one_shot() {
    let (_d, _engine, state) = fresh_state().await;
    build_star(&state).await;

    // One-shot reference via `Traverse` (collected by draining the stream).
    let mut stream = state
        .traverse(Request::new(star_traverse()))
        .await
        .unwrap()
        .into_inner();
    let mut reference: Vec<u64> = Vec::new();
    while let Some(item) = stream.next().await {
        reference.push(item.unwrap().id);
    }
    assert_eq!(reference.len(), 5, "{reference:?}");

    // Page through with limit=2 - expect 3 pages (2+2+1).
    let mut paged: Vec<u64> = Vec::new();
    let mut token = String::new();
    let mut page_count = 0;
    loop {
        let resp = state
            .traverse_paginated(Request::new(TraversePaginatedRequest {
                source: Some(star_traverse()),
                limit: 2,
                page_token: token.clone(),
                tx: None,
            }))
            .await
            .unwrap()
            .into_inner();
        page_count += 1;
        for v in resp.vertices {
            paged.push(v.id);
        }
        if resp.next_page_token.is_empty() {
            break;
        }
        token = resp.next_page_token;
        assert!(page_count < 5, "too many pages - runaway");
    }
    assert_eq!(paged, reference, "paged vs one-shot mismatch");
    assert_eq!(page_count, 3, "expected 2+2+1 pagination shape");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn knn_paginated_prefix_equals_one_shot() {
    let (_d, engine, state) = fresh_state().await;

    // Five vertices each with a distinct embedding; query lies near v1.
    let mut batch = engine.batch();
    for (id, x) in [(1u64, 0.1f32), (2, 0.5), (3, 1.0), (4, 5.0), (5, 9.0)] {
        batch.put_vector(id, &[x]).unwrap();
    }
    engine.apply(batch).unwrap();
    let query = VectorValue {
        components: vec![0.0],
    };

    // One-shot reference KNN with k=4.
    let one_shot = state
        .vector_search(Request::new(VectorSearchRequest {
            query: Some(query.clone()),
            k: 4,
            vertex_type: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let reference: Vec<u64> = one_shot.results.iter().map(|r| r.vertex_id).collect();
    assert_eq!(reference.len(), 4, "{reference:?}");

    // Page with limit=2 - concatenation of the first two pages must
    // equal `reference[..4]`.
    let resp1 = state
        .knn_paginated(Request::new(KnnPaginatedRequest {
            source: Some(VectorSearchRequest {
                query: Some(query.clone()),
                k: 0,
                vertex_type: String::new(),
            }),
            limit: 2,
            page_token: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp1.results.len(), 2);
    assert!(!resp1.next_page_token.is_empty());

    let resp2 = state
        .knn_paginated(Request::new(KnnPaginatedRequest {
            source: Some(VectorSearchRequest {
                query: Some(query.clone()),
                k: 0,
                vertex_type: String::new(),
            }),
            limit: 2,
            page_token: resp1.next_page_token.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp2.results.len(), 2);

    let mut paged: Vec<u64> = Vec::new();
    paged.extend(resp1.results.iter().map(|r| r.vertex_id));
    paged.extend(resp2.results.iter().map(|r| r.vertex_id));
    assert_eq!(paged, reference);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn limit_zero_is_invalid_argument_for_both_rpcs() {
    let (_d, _engine, state) = fresh_state().await;
    build_star(&state).await;

    let err = state
        .traverse_paginated(Request::new(TraversePaginatedRequest {
            source: Some(star_traverse()),
            limit: 0,
            page_token: String::new(),
            tx: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");

    let err = state
        .knn_paginated(Request::new(KnnPaginatedRequest {
            source: Some(VectorSearchRequest {
                query: Some(VectorValue {
                    components: vec![0.0],
                }),
                k: 0,
                vertex_type: String::new(),
            }),
            limit: 0,
            page_token: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_kind_cursor_is_invalid_argument() {
    let (_d, _engine, state) = fresh_state().await;
    build_star(&state).await;

    let knn_token = Cursor::knn(Hlc::new(1, 0), 0).encode();
    let err = state
        .traverse_paginated(Request::new(TraversePaginatedRequest {
            source: Some(star_traverse()),
            limit: 2,
            page_token: knn_token,
            tx: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");

    let trav_token = Cursor::traversal(Hlc::new(1, 0), 0).encode();
    let err = state
        .knn_paginated(Request::new(KnnPaginatedRequest {
            source: Some(VectorSearchRequest {
                query: Some(VectorValue {
                    components: vec![0.0],
                }),
                k: 0,
                vertex_type: String::new(),
            }),
            limit: 2,
            page_token: trav_token,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn garbled_page_token_is_invalid_argument() {
    let (_d, _engine, state) = fresh_state().await;
    build_star(&state).await;

    let err = state
        .traverse_paginated(Request::new(TraversePaginatedRequest {
            source: Some(star_traverse()),
            limit: 2,
            page_token: "!!!not-base64!!!".into(),
            tx: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
}

/// helper: real wall-clock `TrueTime` so writer's
/// `commit_at_ms` and reader's `start_ts` share a scale. Mock seeded
/// at 1k ms would never beat a wall-clock `HlcClock` at 1.778T ms -
/// see `traverse_tx_wiring.rs` for the same rationale.
async fn fresh_state_real_time() -> (TempDir, BedrockEngine, RhizomeServiceState) {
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

    let truetime: Arc<dyn TrueTime> = Arc::new(NtpTrueTime::default());
    let tx_manager = Arc::new(TxManager::with_clock_and_truetime(
        engine.clone(),
        rhizome_common::hlc::HlcClock::new(),
        truetime.clone(),
    ));
    let tx_registry = Arc::new(TxRegistry::new(tx_manager));
    let state = RhizomeServiceState::new(
        engine.clone(),
        Arc::new(handle),
        metrics,
        tx_registry,
        IsolationLevel::Snapshot,
        truetime,
        3_600_000,
        DEFAULT_SOFT_DELETE_TTL_MS,
        0,
    );
    (dir, engine, state)
}

/// tx-bound paginated traversal pins reads to `tx.start_ts`
/// across pages. Reader opens `BeginTx` after `build_star`, then a
/// concurrent autocommit writer overwrites vertex 2. Reader's
/// `TraversePaginated(tx)` walks all pages - every page yields the
/// pre-write snapshot of vertex 2 (or it is skipped from the page
/// because `Transaction::get_vertex` saw the original "Person" at
/// `start_ts`). A live paginated walk on the same engine sees the
/// post-write payload. Proves: (a) the BFS phase routes through
/// `TxRegistry::with_tx` (slot held across pages); (b) `tx.start_ts`
/// is honoured on every page, not just page 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_bound_traverse_paginated_pins_reads_to_start_ts() {
    let (_d, _engine, state) = fresh_state_real_time().await;
    build_star(&state).await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Serializable as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    // Yield wall-clock so writer.commit_at_ms > reader.start_ts.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(Vertex {
                id: 2,
                vertex_type: "Manager".into(),
                properties: vec![],
                embedding: None,
                updated_at: None,
            }),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    // Page through with limit=2 inside the tx - every visited
    // vertex 2 must still have type "Person".
    let mut tx_page_token = String::new();
    let mut tx_visited: Vec<Vertex> = Vec::new();
    for _ in 0..5 {
        let resp = state
            .traverse_paginated(Request::new(TraversePaginatedRequest {
                source: Some(star_traverse()),
                limit: 2,
                page_token: tx_page_token.clone(),
                tx: Some(handle),
            }))
            .await
            .unwrap()
            .into_inner();
        tx_visited.extend(resp.vertices);
        if resp.next_page_token.is_empty() {
            break;
        }
        tx_page_token = resp.next_page_token;
    }
    let v2 = tx_visited
        .iter()
        .find(|v| v.id == 2)
        .expect("vertex 2 visible in tx pagination");
    assert_eq!(
        v2.vertex_type, "Person",
        "tx-bound paginated walk must see pre-write snapshot"
    );

    // Live paginated walk sees writer's update.
    let live = state
        .traverse_paginated(Request::new(TraversePaginatedRequest {
            source: Some(star_traverse()),
            limit: 5,
            page_token: String::new(),
            tx: None,
        }))
        .await
        .unwrap()
        .into_inner();
    let v2_live = live
        .vertices
        .iter()
        .find(|v| v.id == 2)
        .expect("vertex 2 in live page");
    assert_eq!(
        v2_live.vertex_type, "Manager",
        "live paginated walk must see writer"
    );
}

/// when `tx` is set but the session is unknown,
/// `TraversePaginated` must surface as `NotFound` (not silently
/// fall through to the ephemeral path).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn traverse_paginated_with_unknown_tx_handle_returns_not_found() {
    let (_d, _engine, state) = fresh_state().await;
    build_star(&state).await;
    let bogus = TxHandle {
        tx_id: 99_999,
        start_ts: Some(ProtoHlc {
            physical: 1,
            logical: 0,
        }),
    };
    let err = state
        .traverse_paginated(Request::new(TraversePaginatedRequest {
            source: Some(star_traverse()),
            limit: 2,
            page_token: String::new(),
            tx: Some(bogus),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
}
