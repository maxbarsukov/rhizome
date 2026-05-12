//! End-to-end: cursor pagination over real `RocksDB` + MVCC.
//!
//! Exercises cursor pagination against the transaction manager so snapshot
//! pinning (`TxManager::begin_at`) and cross-page stability are
//! verified on top of the storage stack the gateway actually uses.

use std::sync::atomic::{AtomicU64, Ordering};

use bedrock::{BedrockEngine, LockResolver};
use pathfinder_pete::{
    knn_paginated, traverse_paginated, Cursor, PageSpec, PaginatedResult, TraversalSpec,
};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{Edge, Vertex};
use transaxxxtion::TxManager;

static T: AtomicU64 = AtomicU64::new(5_000_000);
fn ticker() -> u64 {
    T.fetch_add(10, Ordering::Relaxed)
}

fn vertex(id: u64, t: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: t.into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

fn edge(from: u64, to: u64, t: &str) -> Edge {
    Edge {
        from,
        to,
        edge_type: t.into(),
        weight: 1.0,
        properties: vec![],
        updated_at: None,
    }
}

/// Seeds a chain of 10 vertices 1..=10 connected by KNOWS so a BFS from
/// 1 visits all of them in a deterministic order.
fn seed_chain() -> (tempfile::TempDir, BedrockEngine, TxManager) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut tx = mgr.begin();
    for id in 1u64..=10 {
        tx.put_vertex(vertex(id, "Person")).unwrap();
    }
    mgr.commit(tx).unwrap();

    let mut batch = engine.batch();
    for i in 1u64..10 {
        batch
            .put_edge_versioned(&edge(i, i + 1, "KNOWS"), Hlc::new(ticker(), 0))
            .unwrap();
    }
    engine.apply(batch).unwrap();

    (dir, engine, mgr)
}

fn collect_all(
    mgr: &TxManager,
    engine: &BedrockEngine,
    spec: &TraversalSpec,
    limit: usize,
) -> (Vec<Vertex>, Hlc) {
    let mut items: Vec<Vertex> = Vec::new();
    let mut tx = mgr.begin();
    let snapshot = tx.start_ts();
    let mut page = PageSpec::new(limit);
    loop {
        let PaginatedResult {
            items: mut chunk,
            next_cursor,
        } = traverse_paginated(
            &mut tx,
            engine,
            &LockResolver::local(engine, 0),
            0,
            spec,
            &page,
        )
        .unwrap();
        items.append(&mut chunk);
        if let Some(c) = next_cursor {
            // Close and reopen at the pinned snapshot to simulate a
            // real multi-request lifecycle.
            mgr.abort(tx);
            tx = mgr.begin_at(snapshot);
            page = PageSpec::new(limit).with_cursor(c);
        } else {
            mgr.abort(tx);
            break;
        }
    }
    (items, snapshot)
}

#[test]
fn traversal_pages_cover_full_bfs_order() {
    let (_d, engine, mgr) = seed_chain();

    // Ground truth: single-pass traverse.
    let mut tx = mgr.begin();
    let snapshot = tx.start_ts();
    let full = pathfinder_pete::traverse(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
    )
    .unwrap();
    mgr.abort(tx);
    assert_eq!(full.len(), 10);

    // Paged traverse from a tx opened at the same snapshot.
    let (paged, snap) = collect_all(&mgr, &engine, &TraversalSpec::new(1), 3);
    assert!(snap >= snapshot);
    assert_eq!(paged.len(), full.len());
    let paged_ids: Vec<u64> = paged.iter().map(|v| v.id).collect();
    let full_ids: Vec<u64> = full.iter().map(|v| v.id).collect();
    assert_eq!(paged_ids, full_ids);
}

#[test]
fn traversal_next_cursor_none_when_last_page_exact() {
    let (_d, engine, mgr) = seed_chain();
    // 10 items, limit=5 -> page 1 full, page 2 full, page 3 empty with
    // no next cursor.
    let mut tx = mgr.begin();
    let snapshot = tx.start_ts();
    let p1 = traverse_paginated(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &PageSpec::new(5),
    )
    .unwrap();
    assert_eq!(p1.items.len(), 5);
    let c1 = p1.next_cursor.expect("page 1 should point to page 2");
    mgr.abort(tx);

    let mut tx = mgr.begin_at(snapshot);
    let p2 = traverse_paginated(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &PageSpec::new(5).with_cursor(c1),
    )
    .unwrap();
    assert_eq!(p2.items.len(), 5);
    assert!(
        p2.next_cursor.is_none(),
        "exhausted input should leave next_cursor == None"
    );
    mgr.abort(tx);
}

#[test]
fn traversal_cursor_with_wrong_snapshot_errors() {
    let (_d, engine, mgr) = seed_chain();

    // Get a legitimate cursor at snapshot A.
    let mut tx_a = mgr.begin();
    let snap_a = tx_a.start_ts();
    let p1 = traverse_paginated(
        &mut tx_a,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &PageSpec::new(3),
    )
    .unwrap();
    let cursor_a = p1.next_cursor.expect("expected more pages");
    mgr.abort(tx_a);
    assert_eq!(cursor_a.snapshot(), snap_a);

    // Open a different snapshot B (fresh begin, not begin_at) and pass
    // cursor_a - pagination must reject it.
    let mut tx_b = mgr.begin();
    let snap_b = tx_b.start_ts();
    assert_ne!(snap_a, snap_b);
    let err = traverse_paginated(
        &mut tx_b,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &PageSpec::new(3).with_cursor(cursor_a),
    )
    .unwrap_err();
    mgr.abort(tx_b);
    assert!(
        matches!(err, pathfinder_pete::PathError::InvalidQuery(ref msg) if msg.contains("snapshot")),
        "expected snapshot mismatch error, got {err:?}"
    );
}

#[test]
fn traversal_limit_zero_rejected() {
    let (_d, engine, mgr) = seed_chain();
    let mut tx = mgr.begin();
    let err = traverse_paginated(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
        &PageSpec::new(0),
    )
    .unwrap_err();
    mgr.abort(tx);
    assert!(matches!(err, pathfinder_pete::PathError::InvalidQuery(_)));
}

#[test]
fn knn_pagination_returns_top_k_across_pages() {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut batch = engine.batch();
    for i in 1u64..=6 {
        // Each vector lies `i` away from origin -> deterministic ordering.
        #[allow(clippy::cast_precision_loss)] // i in 1..=6, lossless in f32
        let v = [i as f32, 0.0, 0.0];
        batch.put_vector(i, &v).unwrap();
    }
    engine.apply(batch).unwrap();

    // Use the tx manager solely to stamp a snapshot (knn is live).
    let tx = mgr.begin();
    let snap = tx.start_ts();
    mgr.abort(tx);

    let q = [0.0f32, 0.0, 0.0];
    let p1 = knn_paginated(&engine, &q, snap, &PageSpec::new(2)).unwrap();
    assert_eq!(p1.items.len(), 2);
    assert_eq!(p1.items[0].id, 1); // distance 1
    assert_eq!(p1.items[1].id, 2);
    let c1 = p1.next_cursor.expect("expected more hits");

    let p2 = knn_paginated(&engine, &q, snap, &PageSpec::new(2).with_cursor(c1)).unwrap();
    assert_eq!(p2.items.len(), 2);
    assert_eq!(p2.items[0].id, 3);
    assert_eq!(p2.items[1].id, 4);
    let c2 = p2.next_cursor.expect("expected still more hits");

    let p3 = knn_paginated(&engine, &q, snap, &PageSpec::new(5).with_cursor(c2)).unwrap();
    assert_eq!(p3.items.len(), 2); // only 5 and 6 remain
    assert_eq!(p3.items[0].id, 5);
    assert_eq!(p3.items[1].id, 6);
    assert!(p3.next_cursor.is_none());
}

#[test]
fn knn_cursor_rejects_snapshot_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mut batch = engine.batch();
    batch.put_vector(1, &[1.0, 0.0]).unwrap();
    batch.put_vector(2, &[2.0, 0.0]).unwrap();
    engine.apply(batch).unwrap();

    let snap_a = Hlc::new(100, 0);
    let snap_b = Hlc::new(200, 0);
    let q = [0.0f32, 0.0];
    let p1 = knn_paginated(&engine, &q, snap_a, &PageSpec::new(1)).unwrap();
    let c1 = p1.next_cursor.unwrap();
    let err = knn_paginated(&engine, &q, snap_b, &PageSpec::new(1).with_cursor(c1)).unwrap_err();
    assert!(
        matches!(err, pathfinder_pete::PathError::InvalidQuery(ref m) if m.contains("snapshot"))
    );
}

#[test]
fn cursor_is_opaque_to_callers() {
    // A traversal cursor is stable across encode/decode and remains
    // usable if the caller round-trips it through a string field
    // (e.g. GraphQL `String` or gRPC `bytes` base64-encoded).
    let c = Cursor::traversal(Hlc::new(42, 7), 99);
    let s = c.encode();
    // Must be ASCII url-safe - no `+`, `/`, `=`.
    assert!(s
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
    let back = Cursor::decode(&s).unwrap();
    assert_eq!(back.snapshot(), c.snapshot());
    assert_eq!(back.offset(), c.offset());
}
