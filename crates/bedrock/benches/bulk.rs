//! Criterion microbench for [`BedrockEngine::bulk_load_vertices`] /
//! [`BedrockEngine::bulk_load_edges`].
//!
//! Target: >= 50 000 rows/s for vertex ingest on a single node. The
//! harness builds a fresh database per
//! iteration so the ingest path always exercises an empty LSM.
//!
//! Run with:
//!   cargo bench -p bedrock --bench bulk

use std::hint::black_box;

use bedrock::BedrockEngine;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Edge, Vertex};
use tempfile::TempDir;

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

fn bench_bulk_load_vertices(c: &mut Criterion) {
    let mut g = c.benchmark_group("bulk_load_vertices");
    for n in [10_000u64, 50_000, 100_000] {
        g.throughput(Throughput::Elements(n));
        g.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            let vs: Vec<Vertex> = (0..n).map(vertex).collect();
            b.iter_batched(
                || {
                    let db_dir = TempDir::new().unwrap();
                    let scratch = TempDir::new().unwrap();
                    let eng = BedrockEngine::open(db_dir.path().join("db")).unwrap();
                    (eng, db_dir, scratch, vs.clone())
                },
                |(eng, _db, scratch, vs)| {
                    let stats = eng
                        .bulk_load_vertices(vs, Hlc::ZERO, scratch.path())
                        .unwrap();
                    black_box(stats);
                },
                criterion::BatchSize::PerIteration,
            );
        });
    }
    g.finish();
}

fn bench_bulk_load_edges(c: &mut Criterion) {
    let mut g = c.benchmark_group("bulk_load_edges");
    for n in [10_000u64, 50_000] {
        g.throughput(Throughput::Elements(n));
        g.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            let es: Vec<Edge> = (0..n).map(|i| edge(i, (i + 1) % n)).collect();
            b.iter_batched(
                || {
                    let db_dir = TempDir::new().unwrap();
                    let scratch = TempDir::new().unwrap();
                    let eng = BedrockEngine::open(db_dir.path().join("db")).unwrap();
                    (eng, db_dir, scratch, es.clone())
                },
                |(eng, _db, scratch, es)| {
                    let stats = eng.bulk_load_edges(es, Hlc::ZERO, scratch.path()).unwrap();
                    black_box(stats);
                },
                criterion::BatchSize::PerIteration,
            );
        });
    }
    g.finish();
}

criterion_group!(benches, bench_bulk_load_vertices, bench_bulk_load_edges);
criterion_main!(benches);
