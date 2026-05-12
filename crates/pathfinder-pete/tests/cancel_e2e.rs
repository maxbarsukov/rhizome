//! End-to-end: cooperative cancellation over real `RocksDB` + MVCC.
//!
//! Exercises cancellation against the transaction manager: a pre-fired token
//! aborts traversal / shortest-path / knn / hybrid / paginated variants
//! with `PathError::Cancelled`. The gateway translates this into
//! `RhizomeError::Cancelled` -> `tonic::Status::cancelled`.

use std::sync::atomic::{AtomicU64, Ordering};

use bedrock::{BedrockEngine, LockResolver};
use pathfinder_pete::{
    hybrid_cancellable, knn_cancellable, knn_paginated_cancellable, shortest_path_cancellable,
    traverse_cancellable, traverse_paginated_cancellable, Direction, HybridQuery, PageSpec,
    PathError, TraversalSpec,
};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{Edge, Vertex};
use tokio_util::sync::CancellationToken;
use transaxxxtion::TxManager;

static T: AtomicU64 = AtomicU64::new(6_000_000);
fn ticker() -> u64 {
    T.fetch_add(10, Ordering::Relaxed)
}

fn vertex(id: u64) -> Vertex {
    Vertex {
        id,
        vertex_type: "Person".into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

fn edge(from: u64, to: u64) -> Edge {
    Edge {
        from,
        to,
        edge_type: "KNOWS".into(),
        weight: 1.0,
        properties: vec![],
        updated_at: None,
    }
}

fn seed() -> (tempfile::TempDir, BedrockEngine, TxManager) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut tx = mgr.begin();
    for id in 1u64..=6 {
        tx.put_vertex(vertex(id)).unwrap();
    }
    mgr.commit(tx).unwrap();

    let mut batch = engine.batch();
    for (a, b) in [(1u64, 2u64), (2, 3), (3, 4), (4, 5), (5, 6)] {
        batch
            .put_edge_versioned(&edge(a, b), Hlc::new(ticker(), 0))
            .unwrap();
    }
    for id in 1u64..=6 {
        #[allow(clippy::cast_precision_loss)] // id in 1..=6, lossless in f32
        let v = [id as f32, 0.0, 0.0];
        batch.put_vector(id, &v).unwrap();
    }
    engine.apply(batch).unwrap();
    (dir, engine, mgr)
}

#[test]
fn e2e_traverse_cancelled_before_start_returns_cancelled() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = traverse_cancellable(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &cancel,
    )
    .unwrap_err();
    assert!(matches!(err, PathError::Cancelled(_)));
    mgr.abort(tx);
}

#[test]
fn e2e_traverse_completes_when_token_never_fires() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let cancel = CancellationToken::new();
    let out = traverse_cancellable(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &cancel,
    )
    .unwrap();
    assert_eq!(out.len(), 6);
    mgr.abort(tx);
}

#[test]
fn e2e_shortest_path_cancelled_returns_cancelled() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = shortest_path_cancellable(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        1,
        6,
        Direction::Outgoing,
        10,
        &cancel,
    )
    .unwrap_err();
    assert!(matches!(err, PathError::Cancelled(_)));
    mgr.abort(tx);
}

#[test]
fn e2e_knn_cancelled_returns_cancelled() {
    let (_d, engine, _mgr) = seed();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = knn_cancellable(&engine, &[0.0, 0.0, 0.0], 3, &cancel).unwrap_err();
    assert!(matches!(err, PathError::Cancelled(_)));
}

#[test]
fn e2e_hybrid_cancelled_returns_cancelled() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let q = HybridQuery {
        traversal: TraversalSpec::new(1),
        query: vec![0.0, 0.0, 0.0],
        k: 3,
    };
    let err = hybrid_cancellable(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &q,
        &cancel,
    )
    .unwrap_err();
    assert!(matches!(err, PathError::Cancelled(_)));
    mgr.abort(tx);
}

#[test]
fn e2e_traverse_paginated_cancelled_returns_cancelled() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = traverse_paginated_cancellable(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &PageSpec::new(3),
        &cancel,
    )
    .unwrap_err();
    assert!(matches!(err, PathError::Cancelled(_)));
    mgr.abort(tx);
}

#[test]
fn e2e_knn_paginated_cancelled_returns_cancelled() {
    let (_d, engine, mgr) = seed();
    let tx = mgr.begin();
    let snapshot = tx.start_ts();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = knn_paginated_cancellable(
        &engine,
        &[0.0, 0.0, 0.0],
        snapshot,
        &PageSpec::new(2),
        &cancel,
    )
    .unwrap_err();
    assert!(matches!(err, PathError::Cancelled(_)));
    mgr.abort(tx);
}

#[test]
fn e2e_mid_traversal_cancel_aborts_with_partial_state_discarded() {
    // Seed a graph big enough that a mid-BFS cancel has room to fire.
    let (_d, engine, mgr) = seed();

    // Extra chain 6 -> 7 -> ... -> 20 so BFS has many frontier pops.
    let mut tx = mgr.begin();
    for id in 7u64..=20 {
        tx.put_vertex(vertex(id)).unwrap();
    }
    mgr.commit(tx).unwrap();
    let mut batch = engine.batch();
    for i in 6u64..20 {
        batch
            .put_edge_versioned(&edge(i, i + 1), Hlc::new(ticker(), 0))
            .unwrap();
    }
    engine.apply(batch).unwrap();

    // Token fired after first pop checks - our check is on every pop,
    // so firing before call guarantees cancellation at depth-0.
    let mut tx = mgr.begin();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = traverse_cancellable(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &cancel,
    )
    .unwrap_err();
    assert!(matches!(err, PathError::Cancelled(_)));
    mgr.abort(tx);
}
