//! Criterion microbench for cursor pagination over MVCC edges.
//!
//! routed `traverse_paginated` through
//! `bedrock::mvcc::scan_*_edges_at(tx.start_ts())` so every page
//! reads under the same edge snapshot. This bench measures the cost
//! of that snapshot-pinned pagination across:
//!
//! * `fanout` - out-degree per vertex (small/medium graphs);
//! * `page_size` - `PageSpec.limit` per page;
//! * one configuration of total result-set walk (multi-page scan).
//!
//! It pairs with `bfs.rs` (one-shot traversal) to expose the
//! per-page overhead independent of the BFS shape. There is no
//! pre-baseline saved in-tree; the numbers below establish
//! one for future regressions.
//!
//! Run with:
//!   cargo bench -p pathfinder-pete --bench cursor

use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bedrock::{mvcc, BedrockEngine, LockResolver};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use pathfinder_pete::{traverse_paginated, Direction, PageSpec, Strategy, TraversalSpec};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{Edge, Vertex};
use transaxxxtion::TxManager;

const SEED: u64 = 0xC0FF_EECA_FE00_0000;
const VERTICES: usize = 1_000;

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

/// Same shape as `bfs.rs::build` but parametrised on fanout only.
/// Edges are MVCC-versioned via `put_edge_versioned` so the
/// post-pagination path resolves them through `scan_*_edges_at`.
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

/// Sanity probe asserting the bench really exercises the MVCC edge
/// read path, not a live-CF shortcut. Three checks:
///
/// 1. `CF_MVCC_EDGES` and `CF_MVCC_EDGES_IN` row counts match - the
///    mirror invariant. If the live writer ever forgets to
///    pair-write the mirror, this fires.
/// 2. Both row counts are within ~5% of `fanout x VERTICES` - the
///    seed loop intended to write `fanout` edges per vertex
///    (modulo self-loop skips). A near-zero count here would mean
///    edges silently slipped onto the live CF only and the bench
///    would be measuring a phantom workload.
/// 3. `mvcc::scan_out_edges_at(1, Hlc::MAX)` returns the same
///    `(from, et, to)` set as the live `engine.scan_out_edges(1)`.
///    Equality of those two views is what makes this bench
///    comparable to a hypothetical live-CF baseline; divergence
///    means the MVCC scan we are timing is not in fact the
///    canonical view of the graph.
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
    let mvcc: std::collections::BTreeSet<(u64, String, u64)> =
        mvcc::scan_out_edges_at(engine, 1, Hlc::new(u64::MAX, 0))
            .expect("mvcc scan")
            .into_iter()
            .map(|e| (e.from, e.edge_type, e.to))
            .collect();
    assert_eq!(
        live, mvcc,
        "live and MVCC views of vertex 1's outgoing edges diverge - pathfinder is not actually \
         reading through MVCC"
    );
    eprintln!(
        "cursor_bench MVCC sanity: fanout={fanout} mvcc_out_rows={out_rows} mvcc_in_rows={in_rows} \
         vertex1_out_edges={}",
        live.len()
    );
}

/// Walk `traverse_paginated` over all pages of a single tx. Returns
/// `(total_items, page_count)` - the bench uses both via `black_box`
/// so the optimiser can't elide the work, and the per-config setup
/// pass uses them to log a one-time sanity line for the docs table.
fn walk_pages(
    mgr: &TxManager,
    engine: &BedrockEngine,
    spec: &TraversalSpec,
    page_limit: usize,
) -> (usize, usize) {
    let mut tx = mgr.begin();
    let mut cursor = None;
    let mut total = 0usize;
    let mut pages = 0usize;
    loop {
        let page = traverse_paginated(
            &mut tx,
            engine,
            &LockResolver::local(engine, 0),
            0,
            spec,
            &PageSpec {
                limit: page_limit,
                cursor,
            },
        )
        .expect("paginate");
        total += page.items.len();
        pages += 1;
        match page.next_cursor {
            Some(next) => {
                let snapshot = next.snapshot();
                drop(tx);
                tx = mgr.begin_at(snapshot);
                cursor = Some(next);
            }
            None => break,
        }
    }
    mgr.abort(tx);
    (total, pages)
}

fn cursor_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("cursor_pagination");
    group.sample_size(20);
    group.measurement_time(Duration::from_secs(8));

    for &fanout in &[4usize, 16] {
        let (_dir, engine, mgr) = build(fanout);
        for &page_limit in &[10usize, 50, 200] {
            // One-time setup pass per (fanout, page_limit) to print
            // the actual `(items, pages)` so the benchmarks document
            // can cite measured numbers instead of guesses. Goes to
            // stderr so criterion's stdout summary isn't polluted.
            {
                let spec = TraversalSpec::new(1)
                    .direction(Direction::Outgoing)
                    .strategy(Strategy::BreadthFirst)
                    .max_depth(3);
                let (items, pages) = walk_pages(&mgr, &engine, &spec, page_limit);
                eprintln!(
                    "cursor_bench setup: fanout={fanout} page_limit={page_limit} items={items} pages={pages}"
                );
            }
            let id = BenchmarkId::new(
                format!("fanout={fanout}"),
                format!("page_limit={page_limit}"),
            );
            group.throughput(Throughput::Elements(VERTICES as u64));
            group.bench_with_input(id, &page_limit, |b, &page_limit| {
                b.iter_with_large_drop(|| {
                    let spec = TraversalSpec::new(1)
                        .direction(Direction::Outgoing)
                        .strategy(Strategy::BreadthFirst)
                        .max_depth(3);
                    let result = walk_pages(&mgr, &engine, &spec, page_limit);
                    black_box(result)
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, cursor_bench);
criterion_main!(benches);
