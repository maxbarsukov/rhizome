//! Criterion microbench for BFS traversal over `bedrock`.
//!
//! Builds a deterministic pseudo-random graph once per benchmark run,
//! then measures `pathfinder_pete::traverse` across a matrix of depths
//! and fan-out sizes. The intent is to track the cost of the edge-CF
//! scan loop and the `HashSet` visited-set - the two hot paths that
//! are likely regression sites when the storage format changes.
//!
//! The graph is a scale-free-ish synthetic: each vertex points to
//! `fanout` random neighbours drawn from a uniform distribution over
//! the vertex ids. Not a realistic social graph, but it keeps both
//! the scan-per-vertex cost and the frontier growth predictable so
//! the bench produces stable numbers across runs.
//!
//! Run with:
//!   cargo bench -p pathfinder-pete --bench bfs

use std::hint::black_box;
use std::time::Duration;

use bedrock::{mvcc, BedrockEngine, LockResolver};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use pathfinder_pete::{traverse, Direction, Strategy, TraversalSpec};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{Edge, Vertex};
use std::sync::atomic::{AtomicU64, Ordering};
use transaxxxtion::TxManager;

const SEED: u64 = 0xA11CE;
const VERTICES: usize = 2_000;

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

/// Build a graph of `VERTICES` nodes where each node has `fanout`
/// outgoing edges to uniformly-random destinations. Returns the tempdir
/// (keep alive!) + engine + tx manager so the bench closure can open
/// transactions without re-seeding.
fn build(fanout: usize) -> (tempfile::TempDir, BedrockEngine, TxManager) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = BedrockEngine::open(dir.path()).expect("open");
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(tick));

    let mut tx = mgr.begin();
    for id in 1..=VERTICES as u64 {
        tx.put_vertex(v(id)).expect("put_vertex");
    }
    mgr.commit(tx).expect("commit");

    let mut rng = StdRng::seed_from_u64(SEED ^ fanout as u64);
    let mut batch = engine.batch();
    for from in 1..=VERTICES as u64 {
        for _ in 0..fanout {
            let to = 1 + rng.gen_range(0..VERTICES as u64);
            if to == from {
                continue;
            }
            batch
                .put_edge_versioned(&e(from, to), Hlc::new(tick(), 0))
                .expect("put_edge_versioned");
        }
    }
    engine.apply(batch).expect("apply");
    assert_mvcc_path_actually_used(&engine, fanout);
    (dir, engine, mgr)
}

/// Sanity probe asserting BFS bench really exercises the MVCC edge
/// read path (post-`pathfinder_pete::traversal::neighbours_of`
/// goes through `mvcc::scan_*_edges_at(tx.start_ts())`).
///
/// 1. `CF_MVCC_EDGES` and `CF_MVCC_EDGES_IN` row counts match -
///    the mirror invariant.
/// 2. Both row counts are within ~5% of `fanout x VERTICES`, modulo
///    self-loop skips. Near-zero would mean edges silently slipped
///    onto live CF only and the bench would be measuring a phantom
///    workload.
/// 3. `mvcc::scan_out_edges_at(1, Hlc::MAX)` returns the same
///    `(from, et, to)` set as live `engine.scan_out_edges(1)`.
///    Equality is what makes pre/post comparison meaningful.
fn assert_mvcc_path_actually_used(engine: &BedrockEngine, fanout: usize) {
    let out_cf = engine.cf_mvcc_edges().expect("cf_mvcc_edges");
    let in_cf = engine.cf_mvcc_edges_in().expect("cf_mvcc_edges_in");
    // both CFs carry a prefix extractor - `full_iterator_cf`
    // routes through total-order seek so this counts every anchor's
    // rows, not just the first prefix bin.
    let out_rows = engine.full_iterator_cf(out_cf).count();
    let in_rows = engine.full_iterator_cf(in_cf).count();
    assert_eq!(
        out_rows, in_rows,
        "edge-CF mirror invariant broken: out CF {out_rows} rows vs in CF {in_rows} rows"
    );
    let expected = fanout * VERTICES;
    let lower = expected * 95 / 100;
    let upper = expected * 105 / 100;
    assert!(
        (lower..=upper).contains(&out_rows),
        "CF_MVCC_EDGES has {out_rows} rows; expected ~{expected} (lower={lower}, upper={upper}) - \
         bench seed wrote to the wrong CF"
    );

    let live: std::collections::BTreeSet<(u64, String, u64)> = engine
        .scan_out_edges(1)
        .expect("live scan")
        .into_iter()
        .map(|e| (e.from, e.edge_type, e.to))
        .collect();
    let mvcc_set: std::collections::BTreeSet<(u64, String, u64)> =
        mvcc::scan_out_edges_at(engine, 1, Hlc::new(u64::MAX, 0))
            .expect("mvcc scan")
            .into_iter()
            .map(|e| (e.from, e.edge_type, e.to))
            .collect();
    assert_eq!(
        live, mvcc_set,
        "live and MVCC views of vertex 1's outgoing edges diverge - pathfinder is not actually \
         reading through MVCC"
    );
    eprintln!(
        "bfs_bench MVCC sanity: fanout={fanout} mvcc_out_rows={out_rows} mvcc_in_rows={in_rows} \
         vertex1_out_edges={}",
        live.len()
    );
}

fn bfs_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("bfs");
    group.sample_size(20);
    group.measurement_time(Duration::from_secs(8));

    for &fanout in &[4usize, 16] {
        let (_dir, engine, mgr) = build(fanout);
        for &depth in &[1usize, 2, 3] {
            let id = BenchmarkId::new(format!("fanout={fanout}"), format!("depth={depth}"));
            group.throughput(Throughput::Elements(VERTICES as u64));
            group.bench_with_input(id, &depth, |b, &depth| {
                b.iter_with_large_drop(|| {
                    let mut tx = mgr.begin();
                    let spec = TraversalSpec::new(1)
                        .direction(Direction::Outgoing)
                        .strategy(Strategy::BreadthFirst)
                        .max_depth(depth);
                    let out =
                        traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec)
                            .expect("traverse");
                    mgr.abort(tx);
                    black_box(out)
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bfs_bench);
criterion_main!(benches);
