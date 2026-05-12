//! Criterion microbench for vector KNN over `bedrock`.
//!
//! The current `BedrockEngine::knn` is an O(N) brute-force scan of
//! `CF_VECTORS`. That's fine for small corpora and is the baseline
//! the HNSW replacement will be compared against. This bench measures
//! the scan cost across corpus size x vector dimensionality x k so
//! the HNSW diff can be compared like-for-like.
//!
//! Run with:
//!   cargo bench -p pathfinder-pete --bench knn

use std::hint::black_box;
use std::time::Duration;

use bedrock::BedrockEngine;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use pathfinder_pete::knn;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const SEED: u64 = 0xBEEF_CAFE;

fn build(n: usize, dim: usize) -> (tempfile::TempDir, BedrockEngine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = BedrockEngine::open(dir.path()).expect("open");
    let mut rng = StdRng::seed_from_u64(SEED ^ (n as u64) ^ (dim as u64).wrapping_mul(31));

    let mut batch = engine.batch();
    for id in 1..=n as u64 {
        let vec: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0f32..1.0f32)).collect();
        batch.put_vector(id, &vec).expect("put_vector");
    }
    engine.apply(batch).expect("apply");
    (dir, engine)
}

fn knn_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("knn");
    group.sample_size(15);
    group.measurement_time(Duration::from_secs(8));

    // A small, a medium, and a "start to hurt" corpus - keeps the run
    // well under a minute on a developer laptop while still being big
    // enough that the HNSW diff has something to beat.
    for &(n, dim) in &[(1_000usize, 64usize), (10_000, 64), (10_000, 256)] {
        let (_dir, engine) = build(n, dim);
        let mut rng = StdRng::seed_from_u64(SEED ^ 0x9E37_79B9);
        let query: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0f32..1.0f32)).collect();

        for &k in &[10usize, 100] {
            let id = BenchmarkId::new(format!("n={n}/dim={dim}"), format!("k={k}"));
            group.throughput(Throughput::Elements(n as u64));
            group.bench_with_input(id, &k, |b, &k| {
                b.iter(|| {
                    let hits = knn(&engine, black_box(&query), k).expect("knn");
                    black_box(hits)
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, knn_bench);
criterion_main!(benches);
