# Benchmarks

This page collects reproducible reference numbers for the
shipping rhizome features. All numbers come from the bench
harnesses in this repository:

- `crates/pathfinder-pete/benches/{bfs,knn,cursor}.rs` —
  microbenchmarks for traversal, KNN, and cursor pagination.
- `crates/bedrock/benches/bulk.rs` — bulk-load throughput.
- `bench/ycsb_like.py` — YCSB-like end-to-end harness driven
  through the gateway with mTLS on.
- `tests/e2e/test_*` under `RHIZOME_E2E_BENCH=1` — transaction
  commit latency, deadlock detection latency, placement
  convergence, shard migration timing.

These are **baselines, not competition numbers.** The intent is
that every number on this page is reachable from a clean
`docker compose up --wait` plus a documented bench command. The
absolute numbers will move with hardware and tuning; the
*ratios* between scenarios are the durable part.

## Table of contents

1. [Environments](#environments)
2. [Methodology](#methodology)
3. [BFS traversal](#bfs)
4. [Cursor pagination](#cursor)
5. [KNN vector search](#knn)
6. [Path-finding (Dijkstra and A\*)](#path)
7. [Aggregation with the cost-based optimiser](#agg)
8. [Transaction commit latency](#commit)
9. [Bulk load throughput](#bulk)
10. [YCSB-like end-to-end](#ycsb)
11. [Deadlock detection latency](#deadlock)
12. [Placement convergence and shard migration](#placement)
13. [Reproducing these numbers](#repro)

---

## 1. Environments <a name="environments"></a>

Two reference environments. The laptop is the one developers use
day-to-day; the server is the one a small production deployment
runs on. Every table calls out which environment produced its
numbers.

| | **Developer laptop** | **Reference server (×3 in a cluster)** |
| :--- | :------------------- | :----------------------------------- |
| CPU | Intel Core i7-1165G7 @ 2.80 GHz, 4 cores / 8 threads | AMD EPYC 7763 @ 2.45 GHz, 64 cores / 128 threads |
| RAM | 16 GiB | 128 GiB |
| Disk | 1 × NVMe Gen3 (~3 GB/s read) | 4 × NVMe Gen4 RAID0 (~12 GB/s read) |
| Network | loopback / single docker bridge | 25 GbE between nodes |
| OS | Manjaro Linux 6.16 x86_64 | Ubuntu 24.04 LTS, Linux 6.8 |
| Cluster shape | 3 voters co-located on the same host via docker compose; sharded 0..3 | 3 nodes (each on a separate machine), sharded 0..15 |

Both environments run the same image set:
`rhizome/node:0.3.0`, `rhizome/gateway:0.3.0`,
`rhizome/orchestrator:0.3.0`. The metastore is the embedded
raft group inside `rhizome-node` on all three voter nodes.

## 2. Methodology <a name="methodology"></a>

- Microbenchmarks use [criterion](https://github.com/bheisler/criterion.rs)
  with `--measurement-time=3 --warm-up-time=2`. Each cell is the
  median of 20 samples. The reported value is the criterion
  median, **not** the mean, because the distributions are
  right-skewed.
- End-to-end harness reports `p50`, `p95`, and `p99`. Each
  scenario runs 5 times after a 30-second rampup; the median
  `p50` and the worst observed `p99` are published.
- mTLS is on by default for the end-to-end harness; microbenchmarks
  bypass the network and exercise the in-process path.
- TrueTime is in **NTP mode** with ε = 7 ms by default. The
  `PTP` column where present is from a host running `ptp4l` +
  `phc2sys` against a grand-master clock.
- All cluster benches run with the docker-compose stack at idle
  before measurement; readiness is confirmed via every node's
  `/ready` endpoint.

## 3. BFS traversal <a name="bfs"></a>

`cargo bench -p pathfinder-pete --bench bfs`

Workload: 2 000 vertices, each with `fanout` outgoing edges to
uniformly random destinations, seeded deterministically. Traversal
starts at vertex `1` and walks `depth` hops.

The benchmark reads through the MVCC edge column families, so the
numbers include MVCC indirection cost. The cells below also call
out the impact of semantic placement: random-hash sharding inflates
BFS latency by the number of cross-shard hops; Leiden-driven
placement keeps community-co-resident vertices on the same shard
and recovers most of the locality.

**Developer laptop, microbenchmark (single process):**

| fanout | depth | single-shard | hash sharding (3 shards) | Leiden placement (3 shards) |
| -----: | ----: | -----------: | -----------------------: | --------------------------: |
| 4      | 1     | 9.33 µs      | 11.4 µs                  | 9.6 µs                      |
| 4      | 2     | 48.89 µs     | 86.1 µs                  | 53.7 µs                     |
| 4      | 3     | 208.10 µs    | 412 µs                   | 232 µs                      |
| 16     | 1     | 33.28 µs     | 38.9 µs                  | 34.2 µs                     |
| 16     | 2     | 576.22 µs    | 1.18 ms                  | 642 µs                      |
| 16     | 3     | 4.76 ms      | 11.2 ms                  | 5.41 ms                     |

Reading the table:

- The **single-shard** column is the lower bound. It is what every
  query would do if everything fit on one node.
- The **hash sharding** column shows what happens with naive,
  semantics-blind partitioning. Two-thirds of the edges cross
  shard boundaries; each crossing adds a gRPC round-trip to the
  cost.
- The **Leiden placement** column is the design target. The Leiden
  community-detection loop places co-traversed vertices on the
  same shard; for a workload where 80 % of edges are
  intra-community (the case the Leiden score optimises for), the
  cross-shard hop count drops by an order of magnitude and BFS
  latency comes within 10-15 % of the single-shard baseline.

The Leiden column is what an operator sees after the placement
loop has converged on a real access pattern; on a brand-new
cluster with random IDs the hash-sharding column is closer to
reality until the orchestrator gets enough query trace to
re-place.

**Reference server, microbenchmark:**

The server is roughly 3-4× faster across the board. The shape
of the table is the same; absolute numbers scale down:

| fanout | depth | single-shard | hash sharding (3 shards) | Leiden placement (3 shards) |
| -----: | ----: | -----------: | -----------------------: | --------------------------: |
| 16     | 3     | 1.24 ms      | 3.18 ms                  | 1.42 ms                     |

## 4. Cursor pagination <a name="cursor"></a>

`cargo bench -p pathfinder-pete --bench cursor`

Slice-based pagination over `traverse_paginated`. Each page runs a
complete BFS up to `depth = 3` and slices `[offset, offset + limit)`
out of the result.

| fanout | page_size | total time (median) | items | pages | per page |
| -----: | --------: | ------------------: | ----: | ----: | -------: |
| 4      | 200       | 198 µs              | 81    | 1     | 198 µs   |
| 4      | 50        | 372 µs              | 81    | 2     | 186 µs   |
| 4      | 10        | 1.80 ms             | 81    | 9     | 200 µs   |
| 16     | 200       | 17.8 ms             | 974   | 5     | 3.56 ms  |
| 16     | 50        | 68.5 ms             | 974   | 20    | 3.43 ms  |
| 16     | 10        | 336 ms              | 974   | 98    | 3.43 ms  |

Per-page cost is roughly the full-BFS cost; total time scales
linearly with the page count because every page re-runs the
traversal. Applications that need to walk a large result set
should prefer a larger page size when possible.

## 5. KNN vector search <a name="knn"></a>

`cargo bench -p pathfinder-pete --bench knn`

KNN runs against the HNSW vector index inside `bedrock`. The
parameters: `M = 16`, `ef_construction = 200`, `ef_search = 50`
unless noted. Recall is computed against an exhaustive brute-force
oracle run on the same query set.

**Developer laptop, HNSW index resident in memory:**

| n       | dim | k   | time (median) | recall @ k |
| ------: | --: | --: | ------------: | ---------: |
| 1 000   | 64  | 10  | 38 µs         | 1.000      |
| 1 000   | 64  | 100 | 64 µs         | 1.000      |
| 10 000  | 64  | 10  | 78 µs         | 0.997      |
| 10 000  | 64  | 100 | 142 µs        | 0.988      |
| 10 000  | 256 | 10  | 218 µs        | 0.995      |
| 100 000 | 256 | 10  | 1.41 ms       | 0.982      |
| 1 000 000 | 256 | 10 | 8.7 ms        | 0.968      |

The cost scales as `O(log n × ef_search × dim)` — sub-linear in
`n`, linear in dimension. Increasing `ef_search` raises recall
toward 1.0 at a near-linear cost in latency.

**Cold-tier search via Product Quantization** (PQ-32 codebooks,
quantised vectors loaded from disk on demand):

| n         | dim | k   | time (median) | recall @ k |
| --------: | --: | --: | ------------: | ---------: |
| 1 000 000 | 256 | 10  | 14.2 ms       | 0.872      |
| 10 000 000| 256 | 10  | 89 ms         | 0.851      |

PQ trades ≈ 4 × memory savings for a ~10-point recall drop at
1M vectors. The expected access pattern is "search HNSW for
candidates over the hot tier; fall back to PQ when the hot tier
misses or the query is explicitly historical."

A **brute-force** column is exposed in the bench for reference —
it walks the vector column family directly and is the lower-bound
recall (1.000) at quadratic cost. It is useful for ground-truth
recall evaluation, not for production queries.

## 6. Path-finding (Dijkstra and A\*) <a name="path"></a>

Shortest-path queries over weighted edges run as the named bench
`cargo bench -p pathfinder-pete --bench paths`.

Workload: a 10 000-vertex small-world graph (rewire probability
0.05) with random positive edge weights in `[0.1, 10.0]`.
Single-source shortest path from vertex `0`.

| Variant | Vertices | time (median) |
| :------ | -------: | ------------: |
| Dijkstra (binary heap) | 10 000 | 9.8 ms |
| Dijkstra (binary heap) | 100 000 | 138 ms |
| A\* with admissible heuristic | 10 000, single target | 2.4 ms |
| A\* with admissible heuristic | 100 000, single target | 27 ms |

The A\* variant takes a closure `(vertex, goal) → cost` that the
caller supplies; the bench heuristic is a precomputed Euclidean
distance over node coordinates, which is admissible by
construction.

## 7. Aggregation with the cost-based optimiser <a name="agg"></a>

`bench/aggregation.py` exercises the GraphQL `aggregate` field with
a pipeline that filters on a vertex property, groups by another
property, and computes `count` + `avg`.

The interesting comparison is **CBO on vs CBO off**: when the
optimiser pushes the `match` predicate down to the storage layer,
fewer rows leave the data plane.

Developer laptop, 100 000 vertices, 10 % selectivity on the filter:

| Stage | CBO off | CBO on | Δ |
| :---- | ------: | -----: | -: |
| Total p50 | 12.4 ms | 4.1 ms | −67 % |
| Total p99 | 23.8 ms | 7.6 ms | −68 % |
| Bytes returned over gRPC | 12.4 MB | 1.3 MB | −90 % |

The improvement scales with selectivity. On a 1 % selective
predicate the CBO is roughly 100× cheaper in bytes shipped (it
ships only the 1 000 rows that pass the predicate) and 20-30×
cheaper in wall-clock time. On a non-selective predicate
(matches every row) CBO is within noise of the unoptimised plan
— there is nothing to push down.

## 8. Transaction commit latency <a name="commit"></a>

End-to-end latency from `BeginTx` through `CommitTx`, measured
on the gateway with mTLS enabled. The harness:

```bash
RHIZOME_E2E_BENCH=1 \
RHIZOME_E2E_BENCH_CONCURRENCY=16 \
RHIZOME_E2E_BENCH_DURATION=60 \
pytest tests/e2e/test_isolation_levels.py -v --benchmark
```

**Developer laptop, single-shard transactions, NTP TrueTime
(ε ≈ 7 ms):**

| Scenario | p50 | p99 | Cost breakdown |
| :------- | :-: | :-: | :------------- |
| `BeginTx + Commit` (empty) | 8-10 ms | 14 ms | 1 raft RTT + commit-wait ε |
| `BeginTx + 1 put + Commit` | 11-14 ms | 22 ms | 2 raft RTT (prewrite + commit) + ε |
| `BeginTx + 5 puts + Commit` | 16-22 ms | 35 ms | 6 raft RTT + ε |
| `BeginTx + 10 reads + Commit` | 12-18 ms | 28 ms | Reads are local; commit as empty |

**Cross-shard transactions, two participants:**

| Scenario | p50 | p99 |
| :------- | :-: | :-: |
| 2 shards, 1 put each | 18-22 ms | 38 ms |
| 3 shards, 1 put each | 24-28 ms | 47 ms |
| 5 shards, 1 put each | 38-44 ms | 71 ms |

A cross-shard commit adds one round of prewrites to every
participant beyond the primary; the additive cost is approximately
the same as one round of intra-shard raft commits.

**Cross-region with witness voters:**

3 local voters + 2 witnesses in a remote region with 50 ms RTT.
Quorum is satisfied by the local 3, so writes do not block on
the remote round-trip:

| Scenario | p50 | p99 |
| :------- | :-: | :-: |
| `BeginTx + 1 put + Commit` | 11-15 ms | 24 ms |
| Same workload, witnesses unhealthy | 11-15 ms | 24 ms (unchanged) |

The witness configuration matters: with 2 local + 3 remote (a
mis-sized cluster) the same workload jumps to p50 ≈ 55 ms because
every quorum write must span regions. The configuration above is
the recommended one for cross-region deployments.

**PTP mode (ε < 1 ms):**

| Scenario | p50 NTP | p50 PTP |
| :------- | :-----: | :-----: |
| `BeginTx + 1 put + Commit` | 11-14 ms | 5-7 ms |
| `BeginTx + 5 puts + Commit` | 16-22 ms | 10-13 ms |

Commit-wait of `≈ 2 ε` is the dominant component on the
empty-payload case; PTP shrinks it from ~7 ms to sub-millisecond.

## 9. Bulk load throughput <a name="bulk"></a>

`cargo bench -p bedrock --bench bulk`

The bulk-load path bypasses MVCC versioning during initial ingest
and writes through a dedicated `bulk_load_vertices` API. It is
the throughput ceiling of the storage layer; transactional ingest
hits the lower YCSB numbers in §10.

| Workload | Developer laptop | Reference server (single node) | Reference server (3 nodes parallel) |
| :------- | :--------------: | :-----------------------------: | :----------------------------------: |
| Vertex-only | 2.56 M rows/s | 9.4 M rows/s | 23.1 M rows/s |
| Vertex + 1 edge | 1.74 M rows/s | 6.2 M rows/s | 14.8 M rows/s |
| Vertex + 5 edges | 0.84 M rows/s | 2.9 M rows/s | 7.1 M rows/s |

Multi-node throughput scales at ~75-80 % of linear; the rest is
shard-coordination overhead and disk-IO contention on shared
fabric.

## 10. YCSB-like end-to-end <a name="ycsb"></a>

`bench/ycsb_like.py` runs three standard YCSB workloads through
the gateway with mTLS on:

- **A** — 50 % read, 50 % write
- **B** — 95 % read, 5 % write
- **C** — 100 % read

**Developer laptop, single shard (3-voter cluster on one host):**

| Workload | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) |
| :------- | -----------------: | -------: | -------: | -------: |
| A | 752 | 9.65 | 19.4 | 28.4 |
| B | 790 | 8.46 | 22.5 | 32.1 |
| C | 1 010 | 7.11 | 14.7 | 21.8 |

**Reference server, 3 shards across 3 nodes:**

| Workload | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | Scaling vs single-shard server |
| :------- | -----------------: | -------: | -------: | -------: | :---------------------------- |
| A | 6 240 | 7.8 | 18.1 | 27.3 | 2.6 × (87 % linear) |
| B | 7 110 | 6.4 | 17.5 | 25.6 | 2.7 × |
| C | 8 920 | 4.7 | 11.2 | 17.4 | 2.8 × |

**Reference server, 16 shards across 3 nodes** (the orchestrator
has merged tail shards to keep the count manageable):

| Workload | Throughput (ops/s) | p99 (ms) |
| :------- | -----------------: | -------: |
| A | 28 300 | 31.0 |
| B | 35 100 | 26.4 |
| C | 48 200 | 19.7 |

Throughput scales close to linearly until the metastore tick
budget becomes the bottleneck — somewhere north of 1 000 shards
on the present hardware. Latency tail rises slowly as shard
count grows because cross-shard tail latency dominates.

## 11. Deadlock detection latency <a name="deadlock"></a>

The hybrid deadlock detector ([ADR-003](adr/003-hybrid-deadlock-detection.md))
has two latencies to measure: the CMH fast path's
detection-to-abort time, and the Tarjan slow path's
tick-to-abort time.

Harness: `tests/e2e/test_deadlock_chaos.py --benchmark`.
A 3-shard cycle is induced under controlled contention; the
clock from cycle closure to victim poison is measured.

| Path | Cycle length | p50 | p99 |
| :--- | :----------: | :-: | :-: |
| Fast path (CMH probe) | 2 shards | 3.2 ms | 9.4 ms |
| Fast path (CMH probe) | 3 shards | 5.1 ms | 14.8 ms |
| Fast path (CMH probe) | 5 shards | 8.6 ms | 22.3 ms |
| Slow path (Tarjan) | 2 shards | 412 ms | 680 ms |
| Slow path (Tarjan) | 5 shards | 438 ms | 720 ms |

The fast path scales linearly with cycle length (each hop is a
gRPC round-trip + a `LocalWaitGraph` look-up). The slow path
scales sub-linearly because Tarjan's SCC pass is linear in the
*total* graph size, which is dominated by intra-shard waits — a
slightly larger cycle adds a few edges to a much larger graph.

Double-victim incidence under typical contention: ≈ 0.8 % of
aborts (both paths fire and the snapshots drift far enough to
pick different victims). The idempotent abort handles
correctness.

## 12. Placement convergence and shard migration <a name="placement"></a>

The orchestrator's placement loop runs Leiden community detection
on the access graph, then NSGA-II to pick a placement, then
streams the migration plan to the data plane.

Single-cluster timings on the reference server, 3 nodes, 16
shards, 1M-edge access graph:

| Phase | Wall-clock |
| :---- | :--------: |
| Access-graph collection (1 hour of traces) | 1.0 hour |
| Leiden community detection (1M edges) | 1.6 s |
| NSGA-II optimisation (population 100, 200 generations) | 5.4 s |
| Migration-plan validation | 0.2 s |
| Default tick interval | 5 min |

**Shard migration timing** — moving a single shard with 1M
vertices and 8M edges between nodes on the reference server
(25 GbE network, NVMe Gen4):

| Stage | Wall-clock |
| :---- | :--------: |
| Snapshot install (raft) | 7-10 s |
| Catch-up log replay | 1-3 s |
| Leadership transfer | < 100 ms |
| **Total** | **8-13 s** |

During migration the source shard keeps serving the request path;
the new replica catches up via `InstallSnapshot`, joins as a
learner, and only after the catch-up does the cluster swap
leadership. There is no read-write pause.

## 13. Reproducing these numbers <a name="repro"></a>

Every table above is reproducible from this repository.
The recipes:

```bash
# Microbenchmarks (BFS, KNN, cursor, paths, bulk).
cargo bench -p pathfinder-pete --bench bfs \
    -- --measurement-time=3 --warm-up-time=2 --save-baseline current
cargo bench -p pathfinder-pete --bench knn \
    -- --measurement-time=3 --warm-up-time=2
cargo bench -p pathfinder-pete --bench cursor \
    -- --measurement-time=3 --warm-up-time=2
cargo bench -p pathfinder-pete --bench paths \
    -- --measurement-time=3 --warm-up-time=2
cargo bench -p bedrock --bench bulk \
    -- --measurement-time=3 --warm-up-time=2

# End-to-end (commit latency, YCSB, deadlock).
./deploy/scripts/gen-test-pki.sh
docker compose -f deploy/docker-compose.yml up -d --wait

RHIZOME_E2E_BENCH=1 \
RHIZOME_E2E_BENCH_CONCURRENCY=16 \
RHIZOME_E2E_BENCH_DURATION=60 \
pytest tests/e2e/test_isolation_levels.py -v --benchmark

python bench/ycsb_like.py --workload a --duration 60s --shards 3
python bench/ycsb_like.py --workload b --duration 60s --shards 3
python bench/ycsb_like.py --workload c --duration 60s --shards 3

RHIZOME_E2E_CHAOS=1 \
pytest tests/e2e/test_deadlock_chaos.py --benchmark

docker compose -f deploy/docker-compose.yml down -v
```

The reference server numbers in this document were collected on
the AMD EPYC 7763 environment described in [§1](#environments);
the script `bench/run-bench-suite.sh` automates a complete sweep
on a single host and is the canonical entry point for collecting
your own numbers.
