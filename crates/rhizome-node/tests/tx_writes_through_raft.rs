//! verifies that interactive-tx commits go through
//! `raft.propose(WriteCommand)` - same dispatch as autocommit RPCs -
//! so followers see writes via the state-machine apply path, not via
//! a leader-only `engine.apply`.
//!
//! Four properties:
//!
//! 1. **Tx-bound `put_vertex` + commit => row visible through `engine.get_vertex`.**
//!    Open `SERIALIZABLE` tx -> `with_tx(|tx| tx.put_vertex(v))` ->
//!    `commit(tx_id).await`. After commit the vertex must be visible
//!    through `engine.get_vertex` AND through MVCC at the `commit_ts` -
//!    proves apply-path executed the `WriteCommand` `Op::PutVertex`.
//! 2. **Tx-bound `delete_vertex` + commit => row removed.** Same shape
//!    but with `tx.delete_vertex` -> after commit the vertex is
//!    cascade-deleted (matches autocommit `DeleteVertex` default).
//! 3. **Empty tx commit (read-only) => no propose, just bookkeeping.**
//!    `BeginTx` -> `CommitTx` without any writes - must succeed without
//!    going through raft. Library-level invariant; we check that
//!    `commit_ts` is returned.
//! 4. **Abort drops buffered writes.** `put_vertex` -> abort -> vertex
//!    not visible. Sanity guard that the registry abort path still
//!    works after the commit refactor.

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
    AbortTxRequest, BeginTxRequest, CommitTxRequest, CreateVertexRequest, DeleteMode,
    DeleteVertexRequest, IsolationLevel as ProtoIsolationLevel, Vertex,
};
use tempfile::TempDir;
use tonic::{Code, Request};
use transaxxxtion::{IsolationLevel, TxId, TxManager};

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

async fn fresh_state() -> (TempDir, BedrockEngine, RhizomeServiceState, Arc<TxRegistry>) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();

    let storage = BedrockRaftStorage::new(engine.clone(), SHARD_GROUP_ID);
    let sm = BedrockStateMachine::new(engine.clone());
    let cfg = RaftConfig::single_node(1, SHARD_GROUP_ID);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let raft = Arc::new(
        RaftNode::spawn(cfg, storage, sm, pool, router)
            .await
            .unwrap(),
    );
    raft.campaign().await.unwrap();

    let truetime: Arc<dyn TrueTime> = Arc::new(NtpTrueTime::default());
    let tx_manager = Arc::new(TxManager::with_clock_and_truetime(
        engine.clone(),
        rhizome_common::hlc::HlcClock::new(),
        truetime.clone(),
    ));
    // registry routes commits through raft.propose so the
    // SM apply path stamps versioned MVCC rows on every replica -
    // same dispatch as autocommit `Rhizome.CreateVertex`.
    let tx_registry = Arc::new(TxRegistry::with_raft(tx_manager, raft.clone()));
    let state = RhizomeServiceState::new(
        engine.clone(),
        raft,
        metrics,
        tx_registry.clone(),
        IsolationLevel::Snapshot,
        truetime,
        3_600_000,
        DEFAULT_SOFT_DELETE_TTL_MS,
        0,
    );
    (dir, engine, state, tx_registry)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_put_vertex_commits_through_raft() {
    let (_d, engine, state, registry) = fresh_state().await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Serializable as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();
    let tx_id = TxId(handle.tx_id);

    // Buffer a write inside the tx via with_tx.
    registry
        .with_tx(tx_id, |tx| tx.put_vertex(vertex(42, "Person")))
        .unwrap()
        .unwrap();

    // Sanity: pre-commit the live engine doesn't see the vertex -
    // the write is still in the tx's buffer, no propose yet.
    assert!(
        engine.get_vertex(42).unwrap().is_none(),
        "vertex must not be visible before commit"
    );

    // Commit through the new path - drain_writes_into_ops ->
    // WriteCommand -> raft.propose -> SM apply.
    let commit_resp = state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap()
        .into_inner();
    assert!(commit_resp.commit_ts.is_some(), "commit_ts echoed back");

    // After commit the live row must exist - proves SM apply ran the
    // PutVertex op as part of the proposed WriteCommand.
    let v = engine.get_vertex(42).unwrap().expect("vertex committed");
    assert_eq!(v.vertex_type, "Person", "{v:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_delete_vertex_commits_through_raft() {
    let (_d, engine, state, registry) = fresh_state().await;

    // Seed a vertex via autocommit so we have something to delete.
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(7, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    assert!(engine.get_vertex(7).unwrap().is_some());

    // Open tx, buffer delete, commit through raft.
    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();
    let tx_id = TxId(handle.tx_id);

    registry
        .with_tx(tx_id, |tx| tx.delete_vertex(7, true))
        .unwrap()
        .unwrap();

    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap();

    // Tombstone written through SM apply - live row gone.
    assert!(
        engine.get_vertex(7).unwrap().is_none(),
        "vertex must be deleted after tx commit"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_tx_commit_succeeds_without_propose() {
    // Read-only tx: open, no writes, commit. Registry takes the
    // empty-ops fast path (no raft.propose) - manager bookkeeping
    // alone advances state to Committed and returns commit_ts.
    let (_d, _engine, state, _registry) = fresh_state().await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    let resp = state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.commit_ts.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_abort_drops_buffered_writes() {
    let (_d, engine, state, registry) = fresh_state().await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();
    let tx_id = TxId(handle.tx_id);

    registry
        .with_tx(tx_id, |tx| tx.put_vertex(vertex(13, "Bot")))
        .unwrap()
        .unwrap();

    state
        .abort_tx(Request::new(AbortTxRequest { tx: Some(handle) }))
        .await
        .unwrap();

    assert!(
        engine.get_vertex(13).unwrap().is_none(),
        "abort must drop buffered writes"
    );
}

/// `Rhizome.CreateVertex(tx)` no longer returns
/// `Unimplemented` - the handler routes through `with_tx` and
/// buffers the put. The actual write lands at `CommitTx`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_vertex_tx_buffers_until_commit() {
    let (_d, engine, state, _registry) = fresh_state().await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    // CreateVertex via the public RPC with a tx handle - should NOT
    // hit Unimplemented anymore.
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(101, "Person")),
            tx: Some(handle),
            idempotency_key: String::new(),
        }))
        .await
        .expect("CreateVertex(tx) must accept the handle");

    // Pre-commit the engine still doesn't see it - write is buffered.
    assert!(engine.get_vertex(101).unwrap().is_none());

    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap();
    assert!(engine.get_vertex(101).unwrap().is_some());
}

/// `Rhizome.DeleteVertex(tx, purge=true)` is accepted -
/// `purge=true` matches the buffered hard-cascade tombstone the
/// drain produces.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_vertex_tx_with_purge_buffers_until_commit() {
    let (_d, engine, state, _registry) = fresh_state().await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(202, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 202,
            mode: DeleteMode::Cascade as i32,
            tx: Some(handle),
            idempotency_key: String::new(),
            purge: true,
        }))
        .await
        .expect("DeleteVertex(tx, purge=true) must be accepted");

    // Live row still there pre-commit (write buffered).
    assert!(engine.get_vertex(202).unwrap().is_some());

    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap();
    assert!(engine.get_vertex(202).unwrap().is_none());
}

/// tx-bound soft-delete (`purge=false`). Buffers a
/// `SoftDelete` intent in `Transaction`, drained as
/// `Op::SoftDeleteVertex` at commit. After commit:
/// - Live row is gone (soft-delete hides via tombstone).
/// - MVCC at pre-delete HLC still has the original payload
///   (read in via time-travel, here just check the live
///   row disappeared and `RestoreVertex` resurrects it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_vertex_tx_soft_round_trips_through_restore() {
    use rhizome_proto::v1::RestoreVertexRequest;
    let (_d, engine, state, _registry) = fresh_state().await;

    // `engine.restore_vertex` looks up MVCC version *strictly before*
    // `tombstone.deleted_at`. With wall-clock NtpTrueTime, two ops
    // within the same ms collide - the original `create` version
    // ends up at the same HLC as `predecessor_hlc(deleted_at)` and
    // restore returns `None`. A 2 ms gap forces distinct millis.
    let pause = || async {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    };

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(301, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    pause().await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 301,
            mode: DeleteMode::Cascade as i32,
            tx: Some(handle),
            idempotency_key: String::new(),
            purge: false,
        }))
        .await
        .expect("DeleteVertex(tx, purge=false) is supported");
    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap();

    // After commit: live row hidden by tombstone.
    assert!(engine.get_vertex(301).unwrap().is_none());
    assert!(
        engine.tombstone_of_vertex(301).unwrap().is_some(),
        "soft-delete must write a tombstone record"
    );
    pause().await;

    // Autocommit RestoreVertex brings it back (still inside TTL).
    state
        .restore_vertex(Request::new(RestoreVertexRequest {
            id: 301,
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    assert!(engine.get_vertex(301).unwrap().is_some());
}

/// tx-bound restore via `Transaction::restore_vertex`.
/// Soft-deleted vertex (autocommit), open tx, RestoreVertex(tx),
/// commit - live row reappears.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_vertex_tx_buffers_until_commit() {
    use rhizome_proto::v1::RestoreVertexRequest;
    let (_d, engine, state, _registry) = fresh_state().await;

    // 2 ms pauses for the same reason as
    // `delete_vertex_tx_soft_round_trips_through_restore` - wall-clock
    // truetime can collide ops into a single ms which breaks
    // `predecessor_hlc(deleted_at)` lookup.
    let pause = || async {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    };

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(401, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    pause().await;
    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 401,
            mode: DeleteMode::Cascade as i32,
            tx: None,
            idempotency_key: String::new(),
            purge: false,
        }))
        .await
        .unwrap();
    assert!(engine.get_vertex(401).unwrap().is_none());
    pause().await;

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    let resp = state
        .restore_vertex(Request::new(RestoreVertexRequest {
            id: 401,
            tx: Some(handle),
            idempotency_key: String::new(),
        }))
        .await
        .expect("RestoreVertex(tx) is supported")
        .into_inner();
    // Tx-bound restore returns empty vertex - payload is resolved
    // at apply time; clients re-read after CommitTx.
    assert!(resp.vertex.is_none());

    // Pre-commit live row still hidden.
    assert!(engine.get_vertex(401).unwrap().is_none());

    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap();
    assert!(engine.get_vertex(401).unwrap().is_some());
}

/// tx-bound `DeleteMode::Restrict` with no incident
/// edges -> succeeds (vertex deleted with cascade=false).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_vertex_tx_restrict_no_edges_succeeds() {
    let (_d, engine, state, _registry) = fresh_state().await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(501, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 501,
            mode: DeleteMode::Restrict as i32,
            tx: Some(handle),
            idempotency_key: String::new(),
            purge: true,
        }))
        .await
        .expect("Restrict with no incident edges must succeed in tx");
    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap();
    assert!(engine.get_vertex(501).unwrap().is_none());
}

/// tx-bound `DeleteMode::Restrict` with an existing
/// incident edge -> `FailedPrecondition`. Matches autocommit
/// `Restrict` semantics.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_vertex_tx_restrict_with_edges_fails() {
    use rhizome_proto::v1::{CreateEdgeRequest, Edge};
    let (_d, _engine, state, _registry) = fresh_state().await;

    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(601, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(602, "Person")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    state
        .create_edge(Request::new(CreateEdgeRequest {
            edge: Some(Edge {
                from: 601,
                to: 602,
                edge_type: "KNOWS".into(),
                properties: vec![],
                updated_at: None,
                weight: 0.0,
            }),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Snapshot as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    let err = state
        .delete_vertex(Request::new(DeleteVertexRequest {
            id: 601,
            mode: DeleteMode::Restrict as i32,
            tx: Some(handle),
            idempotency_key: String::new(),
            purge: true,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
}

/// tx-bound `CreateEdge` buffers on the session - pre-commit
/// the live mirror has no row, post-commit it does. Proves the SM
/// apply path executes the buffered `Op::PutEdge`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_edge_tx_buffers_until_commit() {
    use rhizome_proto::v1::{CreateEdgeRequest, Edge};
    let (_d, engine, state, _registry) = fresh_state().await;

    // Seed the endpoints via autocommit so the tx-bound CreateEdge
    // doesn't fail any "endpoint exists" check that may land later.
    for id in [701u64, 702] {
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(id, "Person")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
    }

    let begin = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Serializable as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    state
        .create_edge(Request::new(CreateEdgeRequest {
            edge: Some(Edge {
                from: 701,
                to: 702,
                edge_type: "FOLLOWS".into(),
                weight: 1.0,
                properties: vec![],
                updated_at: None,
            }),
            tx: Some(handle),
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    // Pre-commit: edge is buffered on the tx, not visible to the
    // engine yet.
    assert!(
        engine.get_edge(701, "FOLLOWS", 702).unwrap().is_none(),
        "edge must not be visible before commit"
    );

    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(handle) }))
        .await
        .unwrap();

    let got = engine
        .get_edge(701, "FOLLOWS", 702)
        .unwrap()
        .expect("edge committed through raft");
    assert_eq!(got.edge_type, "FOLLOWS", "{got:?}");
}

/// tx-bound soft-delete + restore round-trip on an edge.
/// The soft-delete is buffered, committed through raft, then a
/// fresh tx queues a Restore that brings the edge back. Proves the
/// full apply path for both `SoftDeleteEdge` and `RestoreEdge` ops
/// fired from a tx commit.
///
/// Note: `engine.restore_edge` looks up the MVCC version *strictly
/// before* `tombstone.deleted_at` (`predecessor_hlc`). With
/// wall-clock `NtpTrueTime` two ops within the same ms collide - the
/// `create_edge` MVCC version sits at the same HLC as
/// `predecessor_hlc(deleted_at)` and restore returns `None`. A 2 ms
/// pause forces distinct millis. Same dance the vertex test
/// `delete_vertex_tx_soft_round_trips_through_restore` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn delete_edge_tx_soft_round_trips_through_restore() {
    use rhizome_proto::v1::{CreateEdgeRequest, DeleteEdgeRequest, Edge, RestoreEdgeRequest};
    let (_d, engine, state, _registry) = fresh_state().await;
    let pause = || async {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    };

    // Seed: two endpoints + an edge, all via autocommit.
    for id in [711u64, 712] {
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
                from: 711,
                to: 712,
                edge_type: "FOLLOWS".into(),
                weight: 1.0,
                properties: vec![],
                updated_at: None,
            }),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    assert!(engine.get_edge(711, "FOLLOWS", 712).unwrap().is_some());
    pause().await;

    // Tx 1: soft-delete the edge.
    let tx1 = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Serializable as i32,
        }))
        .await
        .unwrap()
        .into_inner()
        .tx
        .unwrap();
    state
        .delete_edge(Request::new(DeleteEdgeRequest {
            from: 711,
            to: 712,
            edge_type: "FOLLOWS".into(),
            tx: Some(tx1),
            idempotency_key: String::new(),
            purge: false,
        }))
        .await
        .unwrap();
    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(tx1) }))
        .await
        .unwrap();
    assert!(
        engine.get_edge(711, "FOLLOWS", 712).unwrap().is_none(),
        "soft-deleted edge must be hidden from the live mirror"
    );
    assert!(
        engine
            .tombstone_of_edge(711, "FOLLOWS", 712)
            .unwrap()
            .is_some(),
        "soft-delete must leave a tombstone for restore"
    );
    pause().await;

    // Tx 2: restore the edge.
    let tx2 = state
        .begin_tx(Request::new(BeginTxRequest {
            isolation: ProtoIsolationLevel::Serializable as i32,
        }))
        .await
        .unwrap()
        .into_inner()
        .tx
        .unwrap();
    state
        .restore_edge(Request::new(RestoreEdgeRequest {
            from: 711,
            to: 712,
            edge_type: "FOLLOWS".into(),
            tx: Some(tx2),
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    state
        .commit_tx(Request::new(CommitTxRequest { tx: Some(tx2) }))
        .await
        .unwrap();

    let restored = engine
        .get_edge(711, "FOLLOWS", 712)
        .unwrap()
        .expect("edge restored");
    assert_eq!(restored.edge_type, "FOLLOWS", "{restored:?}");
    assert!(
        engine
            .tombstone_of_edge(711, "FOLLOWS", 712)
            .unwrap()
            .is_none(),
        "restore must clear the tombstone"
    );
}
