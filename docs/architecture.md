# Architecture

This document is the full tour. Read it if you want to understand which
component does what, which protocols connect them, and why each piece looks
the way it does. For the elevator pitch and the headline diagram, see the
project [README](../README.md). For protocol-level reference (gRPC services,
GraphQL schema, error codes), see [`docs/api.md`](api.md).

## Table of contents

1. [Design goals](#design-goals)
2. [Three planes at a glance](#three-planes)
3. [Data plane](#data-plane)
   1. [`bedrock` — storage engine](#bedrock)
   2. [`clockwork-ferryman` — consensus](#clockwork-ferryman)
   3. [`transaxxxtion` — transaction manager](#transaxxxtion)
   4. [`pathfinder-pete` — graph compute](#pathfinder-pete)
   5. [`chrysalis` — schema evolution](#chrysalis)
   6. [Supporting crates](#supporting-crates)
4. [Control plane](#control-plane)
   1. [Gateway](#gateway)
   2. [Orchestrator](#orchestrator)
5. [Metastore](#metastore)
6. [Cross-cutting concerns](#cross-cutting)
   1. [Time and external consistency](#time)
   2. [Mutual TLS everywhere](#mtls)
   3. [Observability](#observability)
7. [Sharding model](#sharding)
8. [Data lifecycle](#data-lifecycle)
9. [Failure model](#failure)
10. [Architectural decisions](#adrs)
11. [Further reading](#further-reading)

---

## 1. Design goals <a name="design-goals"></a>

rhizome is shaped by a small set of non-negotiable goals. Everything else —
language choices, module boundaries, replication protocol — falls out of
these.

1. **A single logical graph across many machines.** The caller writes
   GraphQL or talks to gRPC services; the partitioning is invisible. No
   "federation layer" stitching shards together at the query plane.
2. **External consistency, not just serialisability.** Two transactions
   that finish in real-time order must commit in that order. This is what
   Spanner calls *external consistency*; it requires globally meaningful
   commit timestamps, which in turn requires a TrueTime-style oracle and
   commit-wait.
3. **Graph-aware at every layer.** Storage, compaction, sharding, and
   compute all know about adjacency. We do not bolt graph semantics on top
   of a generic KV store.
4. **Vector search lives inside the same engine as the graph.** A vertex
   and its embedding share a transaction, a snapshot, and (mostly) a
   column family.
5. **The control plane is autonomous.** Sharding decisions, schema
   migrations, deadlock victims, and load forecasting happen without an
   SRE picking a shard count.
6. **Mutual TLS between every hop.** No plaintext gRPC inside the cluster,
   even for development convenience. The only opt-out is an explicit
   `RHIZOME_INSECURE=true` flag.

The rest of this document explains how the modules realise these goals.

## 2. Three planes at a glance <a name="three-planes"></a>

rhizome has three independently scaled planes:

```mermaid
flowchart TB
  client["Application<br/>(GraphQL · gRPC)"]

  subgraph cp["Control plane · Kotlin"]
    gw["Gateway<br/><i>GraphQL · CBO · sticky tx router · mTLS</i>"]
    orch["Orchestrator<br/><i>Placement (Leiden + NSGA-II) ·<br/>Schema authority · Deadlock slow path ·<br/>Load forecasting · Anomaly detection</i>"]
  end

  subgraph dp["Data plane · rhizome-node x N · Rust"]
    direction TB
    subgraph shards["Shard raft groups (per shard)"]
      direction LR
      n1["node 1<br/>shards {0..k}"]
      n2["node 2<br/>shards {k+1..2k}"]
      n3["node N<br/>shards {...}"]
      n1 <-->|Multi-Raft| n2
      n2 <--> n3
      n3 <--> n1
    end
    subgraph meta["Metastore raft group (x 3 voters, co-located)"]
      direction LR
      m1[("on node 1")]
      m2[("on node 2")]
      m3[("on node 3")]
      m1 <-.-> m2
      m2 <-.-> m3
      m3 <-.-> m1
    end
  end

  obs[("Prometheus + Grafana + OpenTelemetry")]

  client ==>|HTTPS · mTLS| gw
  gw ==>|gRPC · sticky route| shards
  gw -->|shard-map lookup| meta
  orch <-->|membership · leases · wait-graph · schema| meta
  orch -->|migrate · abort · drain| shards

  dp -.->|metrics + traces| obs
  cp -.-> obs
```

| Plane | Language | Job | Latency budget |
| :---- | :------- | :---- | :------------- |
| **Data plane** (`rhizome-node` x N) | Rust | Hot path: storage, raft (shard groups *and* the metastore group), transactions, traversal. Stateful, scaled horizontally with one raft group per shard plus the 3-voter metastore group co-located on three of the nodes. | Sub-millisecond CRUD; commits 8-30 ms end-to-end depending on shape. |
| **Control plane** (Kotlin: `gateway` + `orchestrator`) | Kotlin | Gateway is stateless and on the request path; orchestrator is off-path and runs the autonomic loops. Both are clients of the metastore raft group exposed by the data plane. | Gateway adds ≈ 1-2 ms; orchestrator decisions are minutes-scale. |

The **metastore is not a separate process.** The 3-voter raft group
that holds cluster metadata is scheduled by the same `MultiRaftManager`
that owns the shard raft groups, inside the same `rhizome-node`
binary. The first three nodes in a fresh cluster are the metastore
voters by default; subsequent nodes only carry shard raft groups.

Planes scale on different axes — you typically have 2-3 stateless
gateway/orchestrator replicas behind a load balancer, the metastore
quorum stays at 3 voters regardless of cluster size, and the total
number of `rhizome-node` instances grows with the workload.

---

## 3. Data plane <a name="data-plane"></a>

The data plane is a single binary (`rhizome-node`) that links eight Rust
crates from this workspace into one process. Each crate has one
responsibility; the binary wires them together and exposes a gRPC
surface.

### 3.1 `bedrock` — storage engine <a name="bedrock"></a>

`bedrock` is a graph-native storage engine layered on RocksDB. It is the
only place in the system that touches local disk.

| Concern | How it's solved |
| :------ | :----------------- |
| Base structure | Log-structured merge tree (RocksDB) with graph-aware column families: vertices, two edge-mirrors (in/out), MVCC edge history (in/out), vectors, idempotency tokens, metastore state. |
| Read path | Point lookups go through the block cache (ARC + a neighbour prefetcher that pulls the rest of a vertex's adjacency list when one is read). Range scans are accelerated by prefix Bloom filters keyed on the 8-byte vertex anchor. |
| Write path | A single `WriteBatch` per `WriteCommand` proposal; raft apply turns the batch into a `put_cf` / `delete_cf` sequence inside one atomic commit. |
| Vector index | A native HNSW index (with Product Quantization for the cold tier) lives next to the graph. Hot vectors stay in RAM; quantised cold vectors stream from RocksDB SSTables. |
| Compression | Zstd with dictionaries trained on graph-shaped payloads; delta-of-delta encoding on the monotonic vertex ID space. |
| Field encryption | AES-GCM-SIV (deterministic AEAD) for searchable PII. Per-tenant data-encryption keys are wrapped by a tenant-scoped key-encryption key in a pluggable KMS. |
| Crypto shredding | "Right to be forgotten" deletes are implemented as KMS key destruction; the on-disk ciphertext becomes unreadable without rewriting any SSTable. |
| Bulk loading | A dedicated `bulk_load_*` path that bypasses MVCC versioning during initial ingest and sustains > 2.5 M vertex rows per second on a developer laptop. |
| MVCC retention | A background prune loop honours a read-side retention window before reclaiming old versions. The window is configurable per tenant. |

**Column families.** The current layout (subject to extension, never to
incompatible change) is:

- `default` — small system metadata (cluster id, last-applied raft
  index).
- `vertices` — `vertex_id (u64 BE) → Vertex proto`.
- `edges_out` and `edges_in` — `(from, type, to) → Edge proto`, mirrored
  on both sides for symmetric traversal.
- `mvcc_edges_out` / `mvcc_edges_in` — historical edge versions keyed by
  `(from, type, to, commit_ts)`, scanned by `scan_*_edges_at` for
  time-travel reads.
- `vectors` — `vertex_id → fixed-width float vector`.
- `idempotency` — request-id → response cache with a per-tenant TTL.
- `cf_metastore` — used inside metastore replicas only; never touched
  from the storage node's hot path.

**Why RocksDB and not a from-scratch LSM?** RocksDB has the production
mileage we don't want to relitigate (sufficiently smart compaction, robust
crash recovery, mature Bloom filter infrastructure, working `WriteBatch`
semantics). We pay the cost of one foreign C++ dependency in exchange
for not reimplementing LSM internals.

### 3.2 `clockwork-ferryman` — consensus <a name="clockwork-ferryman"></a>

`clockwork-ferryman` wraps `raft-rs` (the TiKV/PingCAP implementation)
in a state machine that talks to `bedrock`. It owns the log, the
`HardState`, and the tonic-based gRPC transport that replicates entries
between nodes.

| Concern | How it's solved |
| :------ | :----------------- |
| Base protocol | Multi-Raft — one raft group per shard, all groups scheduled on the same tokio runtime by `MultiRaftManager`. |
| Log replication | Pipeline batching: a leader can have many in-flight `AppendEntries` to the same follower; backpressure is credit-based, so a slow disk on the follower never cascades into the leader. |
| Membership changes | Joint consensus (`C_old,new`) is the only supported path. Single-step membership is disabled because it can violate availability during clean configuration changes. |
| Read optimisation | Lease-based reads: the leader serves reads locally inside a renewable lease whose duration is bounded by clock-skew estimates from the TrueTime oracle. |
| Stability | Pre-Vote extension is on by default — a node returning from a partition must win a pre-vote before incrementing terms, which prevents disruptive elections on flap. |
| Geo distribution | Witness voters carry quorum but no log entries. They are useful for stretching a raft group across regions while keeping the median write latency local. |
| Snapshots | Snapshots are taken on the leader and streamed via `InstallSnapshot`; the storage engine has a dedicated `snapshot_handle` API so a follower can stream directly into a fresh column family without copying through user space. |
| Leader transfer | `transfer_leadership_away` is invoked during drain (graceful `SIGTERM`) and during planned maintenance — the leader hands off to the least-loaded replica before stepping down. |
| Transport | tonic over HTTP/2, every connection mutually authenticated against the per-service leaf certificate. mTLS is mandatory and is enforced at the listener, not the application. |

**Why `raft-rs` and not a from-scratch raft?** Same reasoning as RocksDB
— this crate has shipped in TiDB and etcd (the latter via the
`raftlib` family); we get pre-vote, joint consensus, snapshot handling,
and the well-known correctness bug fixes for free.

### 3.3 `transaxxxtion` — transaction manager <a name="transaxxxtion"></a>

`transaxxxtion` is the transaction state machine. It sits between the
gRPC service handlers (which validate inputs and locate shards) and
`clockwork-ferryman` (which serialises the eventual mutations through
raft).

| Concern | How it's solved |
| :------ | :----------------- |
| Isolation level | Serializable Snapshot Isolation by default; SI and READ COMMITTED are exposed as optional via `IsolationLevel` on `beginTx`. |
| Concurrency control | Optimistic MVCC keyed by HLC timestamps; reads see a snapshot at `start_ts`, writes are buffered locally and validated on commit. |
| Conflict detection | The Cahill-Fekete-Röhm conflict graph: edges are added for every `rw`-antidependency observed during the read or write path; commit aborts if it would close a cycle through a "pivot" transaction. |
| Cross-shard writes | A Percolator-style two-phase commit: the coordinator picks a primary lock, prewrites every shard, and commits by raising the primary lock to a written cell. Orphan locks are reclaimed by a lock-cleanup loop with bounded clock skew. |
| Time | A `TrueTime` oracle returns `[earliest, latest]` intervals around the wall clock; `commit_ts` is picked at `latest`, and the commit blocks until *real* time exceeds `latest` (the *commit-wait*) before returning to the caller. This is what gives external consistency. |
| Deadlock detection | Hybrid: a local wait-for graph catches single-node cycles immediately, and Chandy-Misra-Haas probes catch cross-shard cycles on the fast path. The control plane periodically runs a Tarjan SCC pass over the wait-graph snapshot in the metastore for the slow path. See [ADR-003](adr/003-hybrid-deadlock-detection.md) and [ADR-006](adr/006-cmh-probe-algorithm.md). |
| Victim selection | Deterministic: `op_count(tx) * age(tx)` minimised; ties broken by raw tx id. Both the Rust fast-path selector and the Kotlin slow-path selector share the same fixture suite to keep their decisions bit-identical. See [ADR-004](adr/004-deterministic-victim-selection.md). |
| Garbage collection | Epoch-based: a version is reclaimable once every transaction with `start_ts <= delete_ts` has terminated. The retention window is a tenant policy. |
| ABAC | Attribute-based access checks run at the transaction boundary — *before* the prewrite hits storage — so an unauthorised write never enters the raft log. |

### 3.4 `pathfinder-pete` — graph compute <a name="pathfinder-pete"></a>

`pathfinder-pete` is the read-side compute layer. It implements
traversals, shortest paths, KNN lookups, and aggregation pipelines on
top of the bedrock storage and the transaction snapshot.

| Surface | Implementation |
| :------ | :-------------- |
| Adjacency traversal | Bulk-synchronous parallel BFS with push/pull strategy switch: the first hop runs push (each frontier vertex enumerates its out-edges); later hops switch to pull (each candidate checks whether any frontier vertex points to it). Helps when the frontier becomes denser than the candidate set. |
| Weighted shortest path | Dijkstra and A\* with pluggable heuristics for goal-directed search. The heuristic is a function `(vertex, goal) -> non-negative cost`; the implementation guarantees admissibility constraints. |
| Vector search | KNN over the HNSW index in `bedrock`, with optional metadata filters applied through a lazy scan over the candidates. |
| Cursor pagination | A `traverse_paginated` API that returns a cursor encoding `(start_ts, frontier, page_size)`; the gateway uses this cursor to keep paginated results consistent under concurrent writes. |
| Aggregation pipeline | A small set of compose-able stages (filter / project / count / sum / group-by) that the gateway's CBO can push down to the data plane. |
| Cancellation | Every long-running compute call carries a `tokio_util::sync::CancellationToken` so the gateway can drop a slow query without leaking a worker. |

### 3.5 `chrysalis` — schema evolution <a name="chrysalis"></a>

`chrysalis` is the local cache and validator for the schema. The
authoritative store lives on the orchestrator; nodes consume but do not
author schemas.

| Concern | Behaviour |
| :------ | :----------------- |
| Versioning | A git-like DAG. Every schema document has a monotonic version, an optional parent, and a content hash; new versions are committed by the orchestrator under a raft proposal in the metastore. |
| Validation | Stateless: take a wire-format `Vertex` or `Edge`, look up the current schema, and reject early if a required field is missing or a value violates the declared type. |
| Migration | Expand-contract — a writer that wants to add a field publishes a `v+1` schema that makes the new field optional, backfills, then publishes `v+2` that makes it required and drops the optional shim. No write is ever blocked while a migration is in flight. |
| Type inference | A DBSCAN-based clusterer that watches recent writes and suggests `vertex_type` / `edge_type` candidates to the schema author; never auto-applied. |

### 3.6 Supporting crates <a name="supporting-crates"></a>

| Crate | Purpose |
| :---- | :------ |
| `rhizome-common` | Shared types: HLC, TrueTime intervals, vertex/edge IDs, error enums. Has zero dependencies on other rhizome crates. |
| `rhizome-proto` | Generated protobuf/gRPC types from `proto/rhizome/v1/`. Build script is `prost`/`tonic-build`; output is checked in for fast cold-builds. |
| `rhizome-node` | The shipping binary. `main.rs` parses CLI / config, opens `bedrock`, spawns `clockwork-ferryman` for every shard the node holds (and, on the three metastore-voter nodes, an additional raft group for the metastore), wires `transaxxxtion` + `pathfinder-pete` into the gRPC services, and registers the node with the metastore. |
| `rhizome-metastore` | A library crate that defines the metastore raft state machine, key encoding, and gRPC `MetastoreService`. Linked into `rhizome-node` rather than running as a separate binary; see [section 5](#metastore). |

---

## 4. Control plane <a name="control-plane"></a>

The Kotlin control plane is split into two services and a shared
library:

- `control-plane/common` — shared DTOs, gRPC clients (generated by
  `protobuf-gradle-plugin`), retry policy, TLS material loading, metastore
  client.
- `control-plane/gateway` — the user-facing service.
- `control-plane/orchestrator` — the autonomic decision engine.

Both gateway and orchestrator are stateless and trivially replicated
behind a load balancer. The orchestrator elects a single active leader
through a metastore lease (see [ADR-005](adr/005-raft-metastore-group.md));
the other replicas stay warm and take over on lease expiry.

### 4.1 Gateway <a name="gateway"></a>

The gateway is a Ktor server. Concerns by layer:

| Layer | Responsibility |
| :---- | :------------- |
| Transport | HTTPS to clients; tonic gRPC (mTLS) to nodes and metastore. |
| Endpoint | GraphQL over HTTP (`/graphql`) plus a small administrative `/ready`, `/health`, and `/metrics`. |
| Schema | The full SDL lives in `gateway/src/main/resources/schema.graphqls`; the runtime wiring is in `SchemaBuilder.kt`. The schema covers CRUD on vertices/edges, traversals, KNN, aggregations, and the full transaction lifecycle (`beginTransaction` / `commitTransaction` / `abortTransaction` plus `tx: TxHandleInput` on read/write fields). |
| Query planning | A cost-based optimiser turns each GraphQL operation into a sequence of gRPC calls. Estimated costs come from the shard map (number of shards touched), HNSW statistics (KNN selectivity), and recent latency histograms (per-shard p99). |
| Sticky routing | Once a transaction has begun on node N, all subsequent calls in that session route to N. The handle includes `node_id`; the router refuses to mix sessions across nodes. |
| Authentication | JWT bearer tokens on the front edge; mTLS is the only authentication mode on the back edge (every node certificate is signed by the cluster CA). |
| Rate limiting | Token bucket per tenant + per endpoint, with a soft cap that surfaces `429 + Retry-After` rather than dropping connections. |

### 4.2 Orchestrator <a name="orchestrator"></a>

The orchestrator runs the autonomic loops. It does *not* sit on the
request path — every loop reads state from the metastore, decides on a
delta, and proposes it back through a raft transaction.

| Loop | Cadence | What it does |
| :--- | :------ | :----------- |
| Placement | Every 5 min (configurable) | Computes the access graph from query traces, runs Leiden community detection, and turns communities into shard assignments. An NSGA-II optimiser balances three objectives: load, locality (intra-shard edges per query), and migration cost. |
| Schema authority | Triggered by `PublishSchema` | Validates a candidate schema against the current version, computes the migration plan, and proposes it as a raft entry. |
| Deadlock slow path | Every 2 s | Reads the replicated wait-graph snapshot from the metastore, runs Tarjan's SCC algorithm, identifies cycles missed by the CMH fast path, and dispatches `Abort` RPCs to the victim's home node. See [ADR-006](adr/006-cmh-probe-algorithm.md). |
| Load forecasting | Every 1 min | A Temporal Fusion Transformer (offline-trained, online-served) emits 15-60 minute predictions of QPS and per-shard load. Outputs feed the autoscaling policy. |
| Anomaly detection | Continuous | An Isolation-Forest + variational-autoencoder ensemble flags multi-dimensional metric anomalies for SRE attention. |

Leader election uses a metastore lease (TTL 10 s, refreshed at 3 s).
Followers may serve read-only metastore lookups but never propose
mutations.

---

## 5. Metastore <a name="metastore"></a>

The metastore is the source of truth for everything that is *not*
graph data: membership, shard map, leases, replicated wait-graph,
schema versions, tenant configuration, idempotency-window policies.

| Property | Value |
| :------- | :---- |
| Topology | A single raft group with 3 voters, co-located inside `rhizome-node`. By default the three lowest-numbered nodes (`node 1 / 2 / 3`) carry the metastore replica; the rest of the cluster runs shard raft groups only. |
| Process boundary | None separate from `rhizome-node`. The metastore is just another entry in the shared `MultiRaftManager`'s scheduler, with its own state machine and its own column family in the local `bedrock` engine. |
| Storage | Dedicated RocksDB column family (`cf_metastore`) inside the same engine that holds the shard data. Strictly isolated by key prefix; the storage path never reads or writes across the boundary. |
| API | A small gRPC service `MetastoreService` exposed by every node that holds the metastore replica: `Get / Put / Delete / Watch / List`. Watches are server-streamed events keyed by prefix. Non-voter nodes proxy to the current metastore leader. |
| Consistency | Linearizable reads via lease-based reads on the metastore leader; followers serve bounded-stale reads. The metastore leader is elected independently from any shard leader. |
| Bootstrap | First boot: the three designated voters discover each other through static configuration in `MetastoreConfig` and form the initial group via joint consensus. Subsequent voter changes (e.g. promoting a fourth replica for additional regional coverage) go through `AddVoter` proposals. See [ADR-008](adr/008-metastore-bootstrap.md). |
| Failure | Loss of one metastore voter is invisible to clients; loss of two halts metastore writes until quorum is restored. The metastore sits on the path of *control-plane* operations only, not user reads — gateways keep a TTL-bounded cache of the shard map and continue serving reads under metastore quorum loss for the lease lifetime. |

Co-locating the metastore inside `rhizome-node` rather than running it
as a separate service has two motivations:

1. **One raft implementation.** `clockwork-ferryman` is shared between
   shard groups and the metastore group; there is no second `raft-rs`
   port to maintain, no second gRPC transport to tune, no second
   snapshot format to debug.
2. **One operational surface.** Three nodes are enough for both
   storage quorum and metastore quorum on small deployments. On large
   deployments the metastore stays at three voters while the storage
   tier scales out — but the operator still manages a single binary,
   not two.

See [ADR-005](adr/005-raft-metastore-group.md) and
[ADR-007](adr/007-plane-layering.md) for the rationale, and
[ADR-008](adr/008-metastore-bootstrap.md) for the bootstrap and
membership evolution rules.

---

## 6. Cross-cutting concerns <a name="cross-cutting"></a>

### 6.1 Time and external consistency <a name="time"></a>

The transaction layer assumes a TrueTime-style oracle and a hybrid
logical clock (HLC).

**HLC.** Every node carries an HLC `(physical_ms, logical_counter)`. On
every message send and receive, the HLC is bumped to `max(local,
remote) + 1`. This gives a partial order consistent with causality even
when wall clocks disagree, and it is what `start_ts` / `commit_ts` are
expressed in.

**TrueTime.** The oracle returns an interval `[earliest, latest]` where
the true wall-clock time is provably contained. Implementations:

- **NTP mode (default).** `ε ≈ 7 ms` on commodity infrastructure;
  derived from `chrony` / `ntpq` skew estimates.
- **PTP mode.** `ε < 1 ms` when the host runs `ptp4l` / `phc2sys`
  against a grand-master clock. Enabled with `--truetime-source=ptp`.

**Commit-wait.** A read-write transaction with `commit_ts = T` blocks
until *real* time on the coordinator exceeds `T + ε` before it
acknowledges the commit. This is the only mechanism that guarantees
external consistency: if transaction A finishes (the client got the
ack) before transaction B started, no replica may observe B as having
committed before A.

The detailed math, including how `ε` interacts with SSI's abort rate, is
in [`docs/transactions.md`](transactions.md).

See [ADR-002](adr/002-hybrid-time-vs-true-time.md) for the choice between
HLC-only and HLC+TrueTime.

### 6.2 Mutual TLS everywhere <a name="mtls"></a>

Every internal hop authenticates both ends with X.509 certificates
signed by the cluster CA:

- **node ↔ node** for raft traffic and inter-node RPCs.
- **gateway ↔ node** and **gateway ↔ metastore**.
- **orchestrator ↔ node** and **orchestrator ↔ metastore**.
- **control-plane ↔ metastore**.

The leaf certificate's CN must match the docker service hostname (or
the Kubernetes pod DNS name in cluster deployments). The CA is
distributed out of band; the development PKI is generated by
`deploy/scripts/gen-test-pki.sh`.

Plaintext gRPC exists only behind an explicit
`RHIZOME_INSECURE=true` flag for smoke tests.

Certificate rotation is supported via SIGHUP today (process picks up
the new material for newly opened connections). Live hot-rebind without
SIGHUP is on the roadmap.

### 6.3 Observability <a name="observability"></a>

Every component exposes a Prometheus endpoint:

| Component | Headline metrics |
| :-------- | :------------- |
| Data plane | `rhizome_commit_latency_seconds`, `rhizome_ssi_aborts_total`, `rhizome_raft_propose_total`, `rhizome_raft_apply_latency_seconds`, `rhizome_mvcc_retained_versions`, `rhizome_lock_probe_outcomes_total`, `rhizome_snapshot_age_seconds`. |
| Control plane | `deadlock_slow_cycles_total`, `placement_migrations_total`, `schema_versions_active`, gateway query-plan cost histograms, `gateway_request_duration_seconds`. |
| Metastore | `rhizome_metastore_watch_lag_ms_max`, `rhizome_metastore_membership_changes_total`, `rhizome_metastore_lease_expirations_total`. |

In addition, every gRPC method is OpenTelemetry-instrumented; spans
propagate through metadata headers, so a single trace can show:

```
gateway → orchestrator → metastore → node-leader → raft propose → apply → storage commit
```

The full metric catalogue, the Grafana panels, and the alerting rules
live in [`docs/observability.md`](observability.md). The pre-built
dashboards are in `deploy/grafana/`.

---

## 7. Sharding model <a name="sharding"></a>

A *shard* is a contiguous slice of the vertex-id space with all its
incident edges and vectors. The mapping `vertex_id → shard_id` is a
range scheme; the inverse mapping `shard_id → leader_node` lives in
the metastore.

| Question | Answer |
| :------- | :----- |
| How many shards at startup? | A small initial set (e.g. 8) that the orchestrator splits as load grows. |
| What balances them? | The orchestrator's placement loop. Inputs: the access graph (which pairs of vertices co-occur in queries), per-shard QPS, current node load. Algorithm: Leiden community detection + NSGA-II optimisation; outputs: shard splits, merges, and moves. |
| How are moves executed? | Online: a new replica is added to the target node via joint consensus, catches up via snapshot install + log replay, and then the leadership is transferred. The originating replica is removed only after the transfer is acknowledged. |
| What about transactions during a move? | Sticky routing keeps long-running transactions on the source node until commit; new transactions go to the destination once the move's joint-consensus phase completes. |
| Per-shard replication factor? | 3 voters by default, plus optional witness voters in remote regions. Configurable per tenant. |

**Why range and not hash?** Range preserves vertex-id locality, which
makes BSP traversal cheaper (neighbours of a vertex are likely on the
same shard) and lets bulk-loading exploit sequential writes. Hash
sharding wins on uniform-write workloads but loses on graph
traversals; rhizome's target workload is graph-shaped, so range wins.

The "semantic" part comes from Leiden: the orchestrator continuously
adjusts the range boundaries so that *communities discovered in the
access graph* end up co-resident, not random ID ranges.

---

## 8. Data lifecycle <a name="data-lifecycle"></a>

```
write → MVCC version → tombstone (soft delete) → retention prune → cold tier → crypto shred
```

| Stage | Where it lives | Reclamation policy |
| :---- | :------------- | :----------------- |
| Hot data | In-memory blocks + L0/L1 SSTables on NVMe | None — actively read. |
| Warm data | L2+ SSTables on NVMe, columnar layout | Tiering by access frequency (LRU-K + semantic weight). |
| Cold data | S3-compatible object storage (planned tier) | Zstd-level-19 / Brotli compression; offloaded by the orchestrator when access frequency falls below threshold. |
| Soft-deleted | Tombstone column with TTL | Retained for the read-side retention window so time-travel reads still resolve; finally pruned by the background GC loop. |
| Crypto-shredded | KMS key destroyed | Ciphertext stays on disk but becomes unreadable; the next compaction physically discards it without a rewrite. |

Time-travel reads (`GetVertexAt(t)` / `scan_*_edges_at(t)`) are valid
within the retention window. Reads outside the window fail with
`OutOfRetention`.

---

## 9. Failure model <a name="failure"></a>

| Failure | What happens |
| :------ | :----------- |
| One storage node crashes | Each shard whose leader was on the dead node holds a new election (sub-second on a healthy network). Pre-vote prevents disruption on flap. In-flight transactions on the dead node are aborted; clients retry. |
| Quorum loss inside a shard's raft group | That shard's writes pause; reads continue under the leader lease until it expires. The orchestrator's anomaly detector pages SRE. |
| One metastore voter crashes | Invisible. The other two voters carry the quorum. |
| Two metastore voters crash | Metastore writes halt. Storage nodes can still serve reads from their cached shard map for the lease lifetime; new shard moves and schema migrations stop until quorum is restored. |
| Network partition isolating a node | Pre-vote stops the isolated node from disrupting term numbers. Once the partition heals, the node catches up via log replication or snapshot install. |
| Network partition splitting the cluster in half | The minority side stops accepting writes. The majority side keeps going; this is the standard CP trade-off — rhizome chooses consistency over availability inside a partition. |
| Clock skew exceeding `ε` | Commit-wait absorbs skew up to `ε`. Skew beyond `ε` is detected (the TrueTime oracle widens its interval); transactions abort rather than violating external consistency. |
| Disk fills up | RocksDB write stalls propagate as backpressure through raft credit-based flow control; transactions see elevated commit latencies before they fail. The disk-fill alarm trips well before this point. |
| Bad client request | Validated at the gRPC boundary by `chrysalis`. An invalid `Vertex` payload returns `InvalidArgument` without entering the raft log. |
| Schema migration that loses data | Cannot happen by construction — every migration is expand-contract, and the contract step only runs after backfill is verified across all replicas. |

A full chaos-test suite (`tests/e2e/test_chaos.py`, gated by
`RHIZOME_E2E_CHAOS=1`) exercises four of these scenarios under
docker-compose. The CI for this repository runs them on every push to
`main`.

---

## 10. Architectural decisions <a name="adrs"></a>

The decisions that shape the architecture are recorded in `docs/adr/`.
Each ADR is short, dated, and lists the alternatives that were
considered.

| ADR | Topic |
| :-- | :---- |
| [ADR-001](adr/001-tech-decisions.md) | The Rust + Kotlin split for data and control planes. |
| [ADR-002](adr/002-hybrid-time-vs-true-time.md) | HLC alone vs. HLC + TrueTime + commit-wait. |
| [ADR-003](adr/003-hybrid-deadlock-detection.md) | Per-node wait-for graph + cross-shard CMH probes + control-plane Tarjan slow path. |
| [ADR-004](adr/004-deterministic-victim-selection.md) | The shared `op_count × age` selector used by both the Rust fast path and the Kotlin slow path. |
| [ADR-005](adr/005-raft-metastore-group.md) | A standalone raft group for control-plane state rather than reusing the data-plane raft. |
| [ADR-006](adr/006-cmh-probe-algorithm.md) | Chandy-Misra-Haas probes vs. Mitchell-Merritt and other alternatives. |
| [ADR-007](adr/007-plane-layering.md) | Why the metastore is in Rust, separated from the Kotlin orchestrator. |
| [ADR-008](adr/008-metastore-bootstrap.md) | Bootstrap and membership evolution for the metastore raft quorum. |

---

## 11. Further reading <a name="further-reading"></a>

- [`docs/transactions.md`](transactions.md) — SSI + 2PC + TrueTime +
  deadlock detection in one place, with the proofs and the worked
  examples.
- [`docs/api.md`](api.md) — every GraphQL field and every gRPC method,
  with error codes.
- [`docs/deployment.md`](deployment.md) — production deployment: sizing,
  networking, PKI, backups.
- [`docs/observability.md`](observability.md) — the full Prometheus
  catalogue and the Grafana dashboards.
- [`docs/security.md`](security.md) — security architecture: threat
  model, ABAC, field-level encryption, crypto shredding, audit log.
- [`docs/benchmarks.md`](benchmarks.md) — reproducible benchmark setup
  and result tables.
- [`docs/roadmap.md`](roadmap.md) — what lands after `v0.3.0` and the
  longer-horizon vision.

External reading that shaped the design:

- Corbett et al., *Spanner: Google's Globally-Distributed Database*,
  ACM TOCS 2013. Source of the TrueTime model.
- Cahill, Fekete, Röhm, *Serializable Isolation for Snapshot
  Databases*, SIGMOD 2008. Source of the SSI conflict-graph algorithm.
- Peng & Dabek, *Large-scale Incremental Processing Using Distributed
  Transactions and Notifications*, OSDI 2010. Source of the
  Percolator 2PC variant.
- Malkov & Yashunin, *Efficient and robust approximate nearest neighbor
  search using Hierarchical Navigable Small World graphs*, arXiv
  1603.09320. The HNSW algorithm.
- Traag, Waltman, van Eck, *From Louvain to Leiden: guaranteeing
  well-connected communities*, Scientific Reports 2019. The
  community-detection algorithm used by the placement loop.
- Ongaro & Ousterhout, *In Search of an Understandable Consensus
  Algorithm (Extended Version)*. The Raft paper.
