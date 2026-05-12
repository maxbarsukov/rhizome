//! verifies that the proto's `TraverseRequest.tx` field is
//! actually threaded through the production handler - not silently
//! ignored - and that vertex reads inside the walk go through
//! `Transaction::get_vertex` (snapshot-pinned at `tx.start_ts`)
//! rather than `engine.get_vertex` (live).
//!
//! Three properties:
//!
//! 1. **Tx-bound walk pins reads to `tx.start_ts` (snapshot).** Reader
//!    opens `BeginTx` (snapshot at T1) on a graph that has vertex 2 as
//!    "Person", then a concurrent autocommit writer overwrites it to
//!    "Manager" at T2 > T1. Reader's `Traverse(tx)` must still see
//!    "Person" - proof the walk uses `tx.get_vertex` (MVCC snapshot
//!    via `mvcc::get_vertex_at(engine, id, tx.start_ts)`), not the
//!    live CF. A live `Traverse(tx=None)` on the same engine sees
//!    "Manager" - confirms the live-CF fast path stays intact.
//!    SSI-conflict-driven aborts are intentionally NOT tested here:
//!    SSI rw-edges only form between two tx-managed sessions, and
//!    tx-aware writes land in - until then an autocommit
//!    writer never registers in the graph and no rw-edge can be
//!    drawn. That scenario is covered by (Python E2E) once
//!    wires tx writes.
//! 2. **`tx=None` keeps the historical live-CF fast path.** Same star
//!    walk without a tx returns identical vertices. Regression guard
//!    that the new branch didn't break the autocommit path.
//! 3. **Unknown `tx_id` => `NotFound` (not silently degraded).**
//!    A handle whose session was already finalised must fail loudly
//!    so the client knows the snapshot is gone.

use std::sync::Arc;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use rhizome_common::time::{NtpTrueTime, TrueTime};
use rhizome_node::config::DEFAULT_SOFT_DELETE_TTL_MS;
use rhizome_node::{Metrics, RhizomeServiceState, TxRegistry};
use rhizome_proto::v1::rhizome_server::Rhizome;
use rhizome_proto::v1::{
    BeginTxRequest, CreateEdgeRequest, CreateVertexRequest, Direction, Edge, Hlc as ProtoHlc,
    IsolationLevel as ProtoIsolationLevel, TraverseRequest, TxHandle, Vertex,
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

/// Real wall-clock truetime so writer's `commit_at_ms` (sampled via
/// `TrueTime::now().midpoint()`) and reader's `start_ts` (from
/// `HlcClock::tick()`'s `default_now_ms`) sit on the same scale.
///
/// A mock source seeded in the ~1k ms range would be dwarfed by the
/// real-wall-clock `HlcClock` (~1.778T ms today), and the snapshot
/// read would see ALL post-write state (the writer's tiny HLCs are
/// always <= reader's huge `start_ts`).
async fn fresh_state() -> (TempDir, RhizomeServiceState) {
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
    (dir, state)
}

/// Star: 1 -> 2,3,4 over `KNOWS`. Used by the read-side tests.
async fn build_star(state: &RhizomeServiceState) {
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    for id in 2u64..=4 {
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

fn star_traverse(tx: Option<TxHandle>) -> TraverseRequest {
    TraverseRequest {
        start: 1,
        direction: Direction::Out as i32,
        max_depth: 1,
        edge_types: vec![],
        page_size: 0,
        vertex_predicate: None,
        edge_predicate: None,
        tx,
    }
}

async fn drain_traverse(state: &RhizomeServiceState, req: TraverseRequest) -> Vec<Vertex> {
    let mut stream = state
        .traverse(Request::new(req))
        .await
        .unwrap()
        .into_inner();
    let mut out = Vec::new();
    while let Some(item) = stream.next().await {
        out.push(item.unwrap());
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_bound_traverse_pins_reads_to_start_ts() {
    // Reader opens `BeginTx` (snapshot at T1) on a star where vertex 2
    // is "Person". Concurrent autocommit writer overwrites vertex 2
    // to "Manager" at T2 > T1. Reader's `Traverse(tx)` must still see
    // "Person" - proof the walk goes through `tx.get_vertex` (MVCC
    // snapshot at start_ts) and not the live CF.
    //
    // Live `Traverse(tx=None)` on the same engine sees "Manager" -
    // confirms the autocommit fast path is unchanged.
    let (_d, state) = fresh_state().await;
    build_star(&state).await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Serializable as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    // Yield enough wall-clock time that the writer's `commit_at_ms`
    // (from `truetime.now().midpoint()`) is strictly later than the
    // reader's `start_ts` (from `HlcClock::tick()`). Both source
    // `SystemTime::now()` here, so 5 ms is comfortably > NTP epsilon
    // and ms-rounding drift.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(2, "Manager")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    let tx_view = drain_traverse(&state, star_traverse(Some(handle))).await;
    let v2 = tx_view
        .iter()
        .find(|v| v.id == 2)
        .expect("vertex 2 visible in tx view");
    assert_eq!(
        v2.vertex_type, "Person",
        "tx-bound walk must see pre-write snapshot"
    );

    // Live walk sees the post-write state - autocommit path intact.
    let live_view = drain_traverse(&state, star_traverse(None)).await;
    let v2_live = live_view
        .iter()
        .find(|v| v.id == 2)
        .expect("vertex 2 visible in live view");
    assert_eq!(v2_live.vertex_type, "Manager", "live walk must see writer");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn traverse_without_tx_keeps_live_cf_fast_path() {
    // Regression guard: tx=None must hit the historical
    // `traverse_live_cancellable` path. Same star, same neighbours.
    let (_d, state) = fresh_state().await;
    build_star(&state).await;
    let visited: Vec<u64> = drain_traverse(&state, star_traverse(None))
        .await
        .into_iter()
        .map(|v| v.id)
        .collect();
    assert_eq!(visited, vec![2, 3, 4], "{visited:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn traverse_with_unknown_tx_handle_returns_not_found() {
    // A handle whose session was already committed/aborted (or never
    // opened) must surface as `NotFound` so clients don't silently
    // get a live-CF read pretending to be tx-snapshotted.
    let (_d, state) = fresh_state().await;
    build_star(&state).await;
    let bogus = TxHandle {
        tx_id: 99_999,
        start_ts: Some(ProtoHlc {
            physical: 1,
            logical: 0,
        }),
    };
    let mut stream = state
        .traverse(Request::new(star_traverse(Some(bogus))))
        .await
        .unwrap()
        .into_inner();
    let first = stream.next().await.expect("stream produces one terminal");
    let err = first.expect_err("unknown tx must surface as error");
    assert_eq!(err.code(), Code::NotFound, "{err}");
}
