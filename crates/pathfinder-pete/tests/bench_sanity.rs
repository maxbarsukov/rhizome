//! Sanity tests that mirror the seeding logic of the criterion benches
//! in `benches/bfs.rs` and `benches/knn.rs`, then *assert* that the
//! seeded data is actually reachable through the same code paths the
//! benches time. Without this, a regression that made the benches
//! silently scan an empty corpus (or return early) would produce
//! suspiciously-fast numbers and nothing would catch it.
//!
//! These live in `tests/` (not in `benches/` as a `#[cfg(test)]` mod)
//! because `harness = false` benches are intercepted by criterion and
//! their embedded tests never run under `cargo test`.

use bedrock::{BedrockEngine, LockResolver};
use pathfinder_pete::{knn, traverse, Direction, Strategy, TraversalSpec};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{Edge, Vertex};
use std::sync::atomic::{AtomicU64, Ordering};
use transaxxxtion::TxManager;

const BFS_SEED: u64 = 0xA11CE;
const KNN_SEED: u64 = 0xBEEF_CAFE;

fn v(id: u64) -> Vertex {
    Vertex {
        id,
        vertex_type: "Person".into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

fn e(from: u64, to: u64) -> Edge {
    Edge {
        from,
        to,
        edge_type: "KNOWS".into(),
        weight: 1.0,
        properties: vec![],
        updated_at: None,
    }
}

static TICKER: AtomicU64 = AtomicU64::new(1);
fn tick() -> u64 {
    TICKER.fetch_add(1, Ordering::Relaxed)
}

/// Reproduce the BFS bench seeding at a smaller scale, then assert
/// that the traversal actually walks real edges.
fn build_bfs(vertices: u64, fanout: usize) -> (tempfile::TempDir, BedrockEngine, TxManager) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(tick));

    let mut tx = mgr.begin();
    for id in 1..=vertices {
        tx.put_vertex(v(id)).unwrap();
    }
    mgr.commit(tx).unwrap();

    let mut rng = StdRng::seed_from_u64(BFS_SEED ^ fanout as u64);
    let mut batch = engine.batch();
    for from in 1..=vertices {
        for _ in 0..fanout {
            let to = 1 + rng.gen_range(0..vertices);
            if to == from {
                continue;
            }
            batch
                .put_edge_versioned(&e(from, to), Hlc::new(tick(), 0))
                .unwrap();
        }
    }
    engine.apply(batch).unwrap();
    (dir, engine, mgr)
}

#[test]
fn bfs_bench_seed_materializes_real_graph() {
    let (_dir, engine, mgr) = build_bfs(200, 4);

    // Point read: seeded vertex must be there.
    let mut tx = mgr.begin();
    let got = pathfinder_pete::point::get_vertex(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        1,
        0,
    )
    .unwrap()
    .expect("vertex 1 must exist after seeding");
    assert_eq!(got.id, 1);
    assert_eq!(got.vertex_type, "Person");
    mgr.abort(tx);

    // Edge CF must be populated - scan_out_edges is the bench hot path.
    let out = engine.scan_out_edges(1).unwrap();
    assert!(
        !out.is_empty(),
        "scan_out_edges(1) returned empty - bench would scan air"
    );
    assert!(out.len() <= 4, "fanout=4 cap violated: got {}", out.len());
    for edge in &out {
        assert_eq!(edge.from, 1, "edge.from must be 1, got {}", edge.from);
        assert_eq!(edge.edge_type, "KNOWS");
        assert!(edge.to >= 1 && edge.to <= 200, "edge.to out of range");
    }
}

#[test]
fn bfs_bench_traversal_actually_expands_frontier() {
    // Larger fanout so the frontier grows - proves BFS isn't short-circuiting.
    let (_dir, engine, mgr) = build_bfs(200, 16);

    let mut tx = mgr.begin();
    let d1 = traverse(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1)
            .direction(Direction::Outgoing)
            .strategy(Strategy::BreadthFirst)
            .max_depth(1),
    )
    .unwrap();
    mgr.abort(tx);

    let mut tx = mgr.begin();
    let d2 = traverse(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1)
            .direction(Direction::Outgoing)
            .strategy(Strategy::BreadthFirst)
            .max_depth(2),
    )
    .unwrap();
    mgr.abort(tx);

    // depth=0 -> {1}; depth=1 -> {1, neighbours...}; depth=2 -> >= depth=1.
    assert!(
        d1.len() > 1,
        "depth=1 should return start + at least one neighbour, got {}",
        d1.len()
    );
    assert!(
        d2.len() >= d1.len(),
        "depth=2 ({}) must be >= depth=1 ({})",
        d2.len(),
        d1.len()
    );
    // Fanout 16 at depth 2 over 200 vertices always produces meaningful expansion.
    assert!(
        d2.len() > d1.len(),
        "depth=2 ({}) should strictly exceed depth=1 ({}) on a fanout=16 graph",
        d2.len(),
        d1.len()
    );
    // Start vertex is always in the output.
    assert!(d1.iter().any(|x| x.id == 1), "start vertex missing from d1");
    assert!(d2.iter().any(|x| x.id == 1), "start vertex missing from d2");
}

/// Reproduce the KNN bench seeding at a smaller scale, then assert
/// that kNN sees every vector and sorts them correctly.
fn build_knn(n: u64, dim: usize) -> (tempfile::TempDir, BedrockEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mut rng = StdRng::seed_from_u64(KNN_SEED ^ n ^ (dim as u64).wrapping_mul(31));

    let mut batch = engine.batch();
    for id in 1..=n {
        let vec: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0f32..1.0f32)).collect();
        batch.put_vector(id, &vec).unwrap();
    }
    engine.apply(batch).unwrap();
    (dir, engine)
}

#[test]
fn knn_bench_seed_returns_k_sorted_finite_hits() {
    let (_dir, engine) = build_knn(500, 64);
    let query: Vec<f32> = (0..64u32)
        .map(|i| f32::from(u16::try_from(i).unwrap()) * 0.01)
        .collect();

    let hits = knn(&engine, &query, 10).unwrap();
    assert_eq!(
        hits.len(),
        10,
        "expected exactly 10 hits, got {}",
        hits.len()
    );
    for pair in hits.windows(2) {
        assert!(
            pair[0].distance <= pair[1].distance,
            "distances must be ascending: {} > {}",
            pair[0].distance,
            pair[1].distance
        );
    }
    for hit in &hits {
        assert!(
            hit.distance.is_finite(),
            "distance not finite: {}",
            hit.distance
        );
        assert!(hit.distance >= 0.0, "distance negative: {}", hit.distance);
        assert!(
            hit.id >= 1 && hit.id <= 500,
            "id {} out of seeded range",
            hit.id
        );
    }
}

#[test]
fn knn_bench_finds_planted_nearest_neighbour() {
    // Seed a corpus and plant a vector we *know* is closest to the query.
    let (_dir, engine) = build_knn(500, 64);

    let query = vec![0.5f32; 64];
    // Plant an exact match at id=9999 (outside the seeded range 1..=500).
    let mut batch = engine.batch();
    batch.put_vector(9999, &query).unwrap();
    engine.apply(batch).unwrap();

    let hits = knn(&engine, &query, 1).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(
        hits[0].id, 9999,
        "planted exact match should win - got id {}",
        hits[0].id
    );
    assert!(
        hits[0].distance < 1e-6,
        "distance to planted exact match should be ~0, got {}",
        hits[0].distance
    );
}

#[test]
fn knn_bench_respects_k_across_sizes() {
    let (_dir, engine) = build_knn(500, 64);
    let query: Vec<f32> = (0..64).map(|_| 0.0).collect();

    for &k in &[1usize, 10, 100] {
        let hits = knn(&engine, &query, k).unwrap();
        assert_eq!(
            hits.len(),
            k,
            "k={k}: expected {k} hits, got {}",
            hits.len()
        );
    }
}

#[test]
fn knn_bench_dimensions_are_honoured() {
    // A dim=256 corpus must reject a dim=64 query - proves stored
    // dimensionality actually matches what was written.
    let (_dir, engine) = build_knn(100, 256);
    let mismatched_query: Vec<f32> = vec![0.0; 64];
    let err = knn(&engine, &mismatched_query, 5).unwrap_err();
    // Any non-success is enough - the concrete variant is a PathError::Bedrock.
    drop(err);
}
