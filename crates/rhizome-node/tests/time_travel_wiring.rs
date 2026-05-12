//! Verifies that the proto's
//! `GetVertexRequest.as_of_hlc` field actually drives a time-travel
//! read through the production handler - not silently ignored, not
//! conflated with the tx-bound `at_snapshot` path.
//!
//! Five properties:
//!
//! 1. **Round trip.** Two writes at distinct HLCs -> reading at the
//!    earlier HLC sees the first version's payload, reading at the
//!    later HLC (or live) sees the second.
//! 2. **Pre-history HLC = empty.** A read before any version exists
//!    returns an empty vertex (matches `get_vertex_as_of` semantics).
//! 3. **Soft-deleted past lives in MVCC.** After a soft-delete the
//!    live row is gone, but a time-travel read at the pre-tombstone
//!    HLC still returns the original vertex.
//! 4. **Mutually exclusive with `tx`.** Setting both `tx` and
//!    `as_of_hlc` returns `InvalidArgument` so the read time-source
//!    stays unambiguous.
//! 5. **Live read unchanged.** Without `tx` and without `as_of_hlc`
//!    the handler still hits the live-CF fast path - covered
//!    indirectly by the existing CRUD tests, asserted here too as
//!    a regression guard.

use std::sync::Arc;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use rhizome_common::time::{MockTrueTime, TrueTime};
use rhizome_node::config::DEFAULT_SOFT_DELETE_TTL_MS;
use rhizome_node::{Metrics, RhizomeServiceState, TxRegistry};
use rhizome_proto::v1::rhizome_server::Rhizome;
use rhizome_proto::v1::{
    CreateVertexRequest, DeleteMode, DeleteVertexRequest, GetVertexRequest, Hlc as ProtoHlc,
    TxHandle, Vertex,
};
use tempfile::TempDir;
use tonic::{Code, Request};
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

/// Mock truetime that auto-advances one millisecond per `now()` call.
/// Each `propose_ops_with_idempotency` reads `now()` once, so two
/// successive Create RPCs land at distinct HLCs without the test
/// having to thread timestamps explicitly.
fn auto_advancing_truetime(seed_ms: u64) -> Arc<dyn TrueTime> {
    let mock = MockTrueTime::new(seed_ms, 0);
    mock.set_auto_advance(1);
    Arc::new(mock)
}

async fn state_with_truetime(
    truetime: Arc<dyn TrueTime>,
) -> (TempDir, BedrockEngine, RhizomeServiceState) {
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
        truetime,
        3_600_000,
        DEFAULT_SOFT_DELETE_TTL_MS,
        0,
    );
    (dir, engine, state)
}

// Each test below pins HLCs by the proposer-side seed math:
// `MockTrueTime::new(1_000, 0).set_auto_advance(1)` returns 1001 on
// the first `now()` call, 1002 on the second, and so on. Read tests
// match those exact HLCs against the MVCC versions stamped by SM
// apply (`commit_at_ms = truetime.now().midpoint()`).

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn time_travel_read_returns_pre_update_version() {
    // Seed time at 1000; first Create reads `now()` -> 1001 (auto-advance);
    // second Create reads `now()` -> 1002. Read at HLC=1001 must see
    // the first vertex_type, at HLC=1002 the second.
    let truetime = auto_advancing_truetime(1_000);
    let (_d, _engine, state) = state_with_truetime(truetime).await;

    // First version: vertex_type = "Person".
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    // Second version: vertex_type = "Manager" (overwrite).
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Manager")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    // Live read: latest version.
    let live = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 1,
            tx: None,
            at_snapshot: false,
            as_of_hlc: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(live.vertex.unwrap().vertex_type, "Manager");

    // Time-travel read at HLC=1001 - the first Create's commit_at_ms.
    let past = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 1,
            tx: None,
            at_snapshot: false,
            as_of_hlc: Some(ProtoHlc {
                physical: 1_001,
                logical: 0,
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    let v = past.vertex.expect("pre-update version exists");
    assert_eq!(v.vertex_type, "Person");

    // Time-travel read at HLC=1002 - the second Create's commit_at_ms.
    let later = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 1,
            tx: None,
            at_snapshot: false,
            as_of_hlc: Some(ProtoHlc {
                physical: 1_002,
                logical: 0,
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(later.vertex.unwrap().vertex_type, "Manager");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_before_history_returns_empty() {
    let truetime = auto_advancing_truetime(1_000);
    let (_d, _engine, state) = state_with_truetime(truetime).await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(7, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    // The first Create reads now=1001; HLC=500 is strictly before
    // any version -> empty.
    let resp = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 7,
            tx: None,
            at_snapshot: false,
            as_of_hlc: Some(ProtoHlc {
                physical: 500,
                logical: 0,
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        resp.vertex.is_none(),
        "pre-history time-travel must return empty"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn time_travel_sees_pre_tombstone_version_after_soft_delete() {
    // Soft-delete is a write at versioned commit_ts, so the pre-
    // tombstone MVCC version remains addressable through `as_of_hlc`.
    // Without versioned writes, this read would have returned empty
    // even though restore would have worked.
    let truetime = auto_advancing_truetime(1_000);
    let (_d, _engine, state) = state_with_truetime(truetime).await;

    // Create reads now=1001.
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(50, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    // Delete reads now=1002, stamps the tombstone at HLC=1002.
    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 50,
            mode: DeleteMode::Cascade as i32,
            tx: None,
            idempotency_key: String::new(),
            purge: false,
        }))
        .await
        .unwrap();

    // Live read: gone.
    let live = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 50,
            tx: None,
            at_snapshot: false,
            as_of_hlc: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(live.vertex.is_none(), "soft-delete should hide live row");

    // Time-travel to before the tombstone.
    let past = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 50,
            tx: None,
            at_snapshot: false,
            as_of_hlc: Some(ProtoHlc {
                physical: 1_001,
                logical: 0,
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    let v = past.vertex.expect("pre-tombstone version still in MVCC");
    assert_eq!(v.id, 50);
    assert_eq!(v.vertex_type, "Person");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_and_as_of_hlc_together_are_invalid_argument() {
    let truetime = auto_advancing_truetime(1_000);
    let (_d, _engine, state) = state_with_truetime(truetime).await;

    let err = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 1,
            tx: Some(TxHandle {
                tx_id: 0,
                start_ts: None,
            }),
            at_snapshot: true,
            as_of_hlc: Some(ProtoHlc {
                physical: 1_000,
                logical: 0,
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_read_path_unchanged_when_neither_field_set() {
    // Regression guard: even after the as_of_hlc plumbing landed,
    // the no-tx, no-as_of_hlc path must keep using `engine.get_vertex`
    // (live CF). If a future refactor accidentally routes everything
    // through MVCC, this test catches it because `get_vertex_as_of`
    // would need an HLC >= commit_at_ms - but the live CF is HLC-free
    // and always returns the latest.
    let truetime = auto_advancing_truetime(1_000);
    let (_d, _engine, state) = state_with_truetime(truetime).await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(99, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    let resp = state
        .get_vertex(Request::new(GetVertexRequest {
            id: 99,
            tx: None,
            at_snapshot: false,
            as_of_hlc: None,
        }))
        .await
        .unwrap()
        .into_inner();
    let v = resp.vertex.expect("live read must return the vertex");
    assert_eq!(v.id, 99);
}
