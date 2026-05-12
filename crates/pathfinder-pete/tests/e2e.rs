//! End-to-end tests that exercise the full `pathfinder-pete` surface
//! - point reads, traversal, shortest path, KNN, and hybrid - against
//! a single bedrock + transaxxxtion stack.
//!
//! These tests prove the query layer composes correctly over MVCC
//! vertices and live edges without any special-case wiring on the
//! storage side.

use bedrock::{BedrockEngine, LockResolver};
use pathfinder_pete::{
    hybrid, knn, point, shortest_path, traverse, Direction, HybridQuery, Strategy, TraversalSpec,
};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{Edge, Vertex};
use std::sync::atomic::{AtomicU64, Ordering};
use transaxxxtion::TxManager;

static T: AtomicU64 = AtomicU64::new(5_000_000);
fn ticker() -> u64 {
    T.fetch_add(10, Ordering::Relaxed)
}

fn vertex(id: u64, kind: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: kind.into(),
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

/// Mini social graph used across all e2e tests.
///   * Persons: 1..=5; Bots: 10, 11
///   * Friendship: 1-2-3-4-5 chain of KNOWS
///   * 1 LIKES 10 (a bot); 2 LIKES 11
///   * Vectors at [id, 0, 0] for 1..=5 and bots.
fn build() -> (tempfile::TempDir, BedrockEngine, TxManager) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut tx = mgr.begin();
    for id in 1u64..=5 {
        tx.put_vertex(vertex(id, "Person")).unwrap();
    }
    tx.put_vertex(vertex(10, "Bot")).unwrap();
    tx.put_vertex(vertex(11, "Bot")).unwrap();
    mgr.commit(tx).unwrap();

    let mut batch = engine.batch();
    for (a, b) in [(1, 2), (2, 3), (3, 4), (4, 5)] {
        batch
            .put_edge_versioned(&edge(a, b, "KNOWS"), Hlc::new(ticker(), 0))
            .unwrap();
    }
    batch
        .put_edge_versioned(&edge(1, 10, "LIKES"), Hlc::new(ticker(), 0))
        .unwrap();
    batch
        .put_edge_versioned(&edge(2, 11, "LIKES"), Hlc::new(ticker(), 0))
        .unwrap();
    for id in [1u64, 2, 3, 4, 5, 10, 11] {
        #[allow(clippy::cast_precision_loss)]
        let v = [id as f32, 0.0, 0.0];
        batch.put_vector(id, &v).unwrap();
    }
    engine.apply(batch).unwrap();

    (dir, engine, mgr)
}

#[test]
fn e2e_point_reads_match_writes() {
    let (_d, engine, mgr) = build();
    let mut tx = mgr.begin();
    let v = point::get_vertex(&mut tx, &engine, &LockResolver::local(&engine, 0), 3, 0)
        .unwrap()
        .unwrap();
    assert_eq!(v.id, 3);
    assert_eq!(v.vertex_type, "Person");
    let e = point::get_edge(&tx, &engine, 1, "KNOWS", 2)
        .unwrap()
        .unwrap();
    assert_eq!(e.from, 1);
    assert_eq!(e.to, 2);
    mgr.abort(tx);
}

#[test]
fn e2e_traversal_respects_edge_filter() {
    let (_d, engine, mgr) = build();
    let mut tx = mgr.begin();
    let spec = TraversalSpec::new(1)
        .max_depth(5)
        .edge_filter(|e: &Edge| e.edge_type == "KNOWS");
    let visited: Vec<u64> = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec)
        .unwrap()
        .into_iter()
        .map(|v| v.id)
        .collect();
    let set: std::collections::HashSet<u64> = visited.into_iter().collect();
    // KNOWS-only reaches the full 1..=5 chain and nothing else.
    assert_eq!(set, [1, 2, 3, 4, 5].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn e2e_shortest_path_across_chain() {
    let (_d, engine, mgr) = build();
    let mut tx = mgr.begin();
    let p = shortest_path(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        1,
        5,
        Direction::Outgoing,
        10,
    )
    .unwrap()
    .unwrap();
    assert_eq!(p, vec![1, 2, 3, 4, 5]);
    mgr.abort(tx);
}

#[test]
fn e2e_knn_sees_all_vectors() {
    let (_d, engine, _mgr) = build();
    let hits = knn(&engine, &[3.0, 0.0, 0.0], 3).unwrap();
    let ids: Vec<u64> = hits.iter().map(|h| h.id).collect();
    // [3, 0, 0] is a stored vector (id=3). Nearest 3 include id=3 first.
    assert_eq!(ids[0], 3);
    assert_eq!(ids.len(), 3);
}

#[test]
fn e2e_hybrid_restricts_knn_to_persons_within_two_hops() {
    let (_d, engine, mgr) = build();
    let mut tx = mgr.begin();
    let q = HybridQuery {
        traversal: TraversalSpec::new(1)
            .max_depth(2)
            .vertex_filter(|v: &Vertex| v.vertex_type == "Person"),
        query: vec![3.0, 0.0, 0.0],
        k: 5,
    };
    let ids: Vec<u64> = hybrid(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &q)
        .unwrap()
        .into_iter()
        .map(|h| h.id)
        .collect();
    // Reachable Persons within 2 hops of 1 = {1, 2, 3}. Bot 10 is filtered out.
    let set: std::collections::HashSet<u64> = ids.iter().copied().collect();
    assert_eq!(set, [1, 2, 3].into_iter().collect());
    assert!(!set.contains(&10));
    mgr.abort(tx);
}

#[test]
fn e2e_mvcc_snapshot_isolation_holds_during_query() {
    let (_d, engine, mgr) = build();

    // Reader begins before writer lands.
    let mut reader = mgr.begin();

    let mut writer = mgr.begin();
    writer.put_vertex(vertex(3, "Ghost")).unwrap();
    mgr.commit(writer).unwrap();

    // Reader still sees pre-writer snapshot.
    let seen = point::get_vertex(&mut reader, &engine, &LockResolver::local(&engine, 0), 3, 0)
        .unwrap()
        .unwrap();
    assert_eq!(seen.vertex_type, "Person");

    // Traversal from 1 should also see the pre-writer view of vertex 3
    // (type Person still satisfies the filter).
    let spec = TraversalSpec::new(1)
        .strategy(Strategy::BreadthFirst)
        .max_depth(5)
        .vertex_filter(|v: &Vertex| v.vertex_type == "Person");
    let ids: std::collections::HashSet<u64> = traverse(
        &mut reader,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &spec,
    )
    .unwrap()
    .into_iter()
    .map(|v| v.id)
    .collect();
    assert!(ids.contains(&3));
    mgr.abort(reader);

    // A fresh reader sees the new type.
    let mut reader2 = mgr.begin();
    let after = point::get_vertex(
        &mut reader2,
        &engine,
        &LockResolver::local(&engine, 0),
        3,
        0,
    )
    .unwrap()
    .unwrap();
    assert_eq!(after.vertex_type, "Ghost");
    mgr.abort(reader2);
}
