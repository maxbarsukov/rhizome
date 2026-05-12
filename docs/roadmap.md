# Roadmap

This is the long-horizon picture: the named milestones beyond
the current `v0.3.0`, with the shipping order, the rough scope,
and the design rationale. The README's
[Roadmap section](../README.md#roadmap) is the elevator pitch;
this document expands it.

Two notes before the list:

- The version numbers in this document are **targets**, not
  commitments. Scope on each release is fixed in advance; the
  date moves as scope settles.
- Items in a later release implicitly assume the items in
  earlier releases are in place. Calling out every dependency
  would be tedious, so the order itself is the dependency graph.

## Table of contents

1. [Near-term: paths to v1.0](#near-term)
   1. [v0.4 — Security & Compliance Full](#v04)
   2. [v0.5 — Autonomy v2: predictive and adaptive](#v05)
   3. [v0.6 — Observability++, Backup, Chaos](#v06)
   4. [v0.7 — Developer Experience & Ecosystem](#v07)
2. [v1.0 — Production GA floor](#v10)
3. [v1.1 — Expansion](#v11)
4. [v1.2 — Intelligence](#v12)
5. [v1.3+ — Research frontier](#v13)
6. [Cross-cutting quality work](#cross)
7. [What this roadmap deliberately omits](#omits)

---

## 1. Near-term: paths to v1.0 <a name="near-term"></a>

Four minor releases between `v0.3.0` and the v1.0 production
floor. Each adds one cohesive capability surface; each releases
on its own when its scope ships.

### 1.1 v0.4 — Security & Compliance Full <a name="v04"></a>

`v0.3.0` already enforces mutual TLS between every internal hop.
`v0.4` finishes the security surface end-to-end.

| Subsystem | Scope |
| :-------- | :---- |
| ABAC policy engine | Rego-derived DSL, hot-reloaded from the metastore, enforced at the transaction boundary. RBAC as a thin policy layer on top. |
| Cert rotation | SPIFFE/SPIRE integration as an alternative to the file-based PKI; hot-rebind of TLS material under load without dropped connections. |
| Field-level encryption | AES-GCM-SIV (deterministic AEAD) for searchable PII; random-nonce AEAD for non-searchable fields. Pluggable key provider (AWS KMS, GCP KMS, Vault Transit). |
| Crypto shredding | KMS key destruction for GDPR right-to-be-forgotten, with explicit `rhizome-ctl gdpr shred` ergonomics. |
| Audit log | Merkle-tree-chained WORM column family with external anchor publication (S3 Object Lock); SIEM streaming over Syslog and CEF. |
| Rate limiting | Per-tenant token-bucket with cost weights per endpoint; back-pressure surfaced as `429 + Retry-After`. |
| Multi-tenancy isolation | Tenant-scoped key prefixes in storage; tenant-scoped DEKs; tenant-pinned quota counters in the metastore. |
| Disk encryption | RocksDB env-wrapper with AES-256 over the SST layer, KMS-unlocked at boot. |

Acceptance: every numbered item in [§12 of `security.md`](security.md#hardening)
is checkable from `rhizome-ctl` against a running cluster.

### 1.2 v0.5 — Autonomy v2: predictive and adaptive <a name="v05"></a>

`v0.3.0` ships the heuristic NSGA-II placement loop. `v0.5`
turns the placement and autoscaling loops from reactive to
predictive.

| Subsystem | Scope |
| :-------- | :---- |
| Load forecasting | Temporal Fusion Transformer trained on Prometheus history; 15-minute to 1-hour QPS / shard-load predictions. Inputs feed an autoscaling policy that pre-warms replicas. |
| Anomaly detection | Isolation-Forest + variational-autoencoder ensemble over the multi-dimensional metric stream. SRE pages with a structured "this is unusual" signal, not raw threshold breaches. |
| RL-driven placement | PPO policy trained inside the in-tree Digital Twin simulator, replacing the heuristic NSGA-II loop. A safety net limits per-tick migration cost so a misbehaving policy cannot stampede the cluster. |
| Digital Twin | A discrete-event simulator of the cluster; "what-if?" runs for placement plans before they ship. |
| Federated learning | Per-shard local training of vertex embedding updates without exporting raw data; FedAvg aggregation under differential-privacy noise. |
| Autonomy level | L3 (adaptive) — system continuously self-optimises; SRE observes metrics and steps in only on alerts. |

Acceptance: a 90-day operator dashboard shows that placement
decisions are increasingly RL-driven and the SRE intervention
count is monotonically declining.

### 1.3 v0.6 — Observability++, Backup, Chaos <a name="v06"></a>

Operations as a first-class capability.

| Subsystem | Scope |
| :-------- | :---- |
| Distributed tracing | OpenTelemetry end-to-end through gateway → orchestrator → node → raft → storage. Trace exemplars in Prometheus link directly to Tempo / Jaeger. |
| Long-horizon telemetry | ClickHouse sink for high-cardinality metrics that Prometheus is not the right home for (per-tenant detail, per-trace-id cohorts). |
| Backup & PITR | Incremental backup from RocksDB checkpoint + raft log delta to S3-compatible storage; point-in-time restore selecting any HLC within the retention window. Encrypted backups with their own KMS key. |
| Chaos API | Admin gRPC for in-cluster fault injection: `ChaosPartition`, `ChaosLatency`, `ChaosCrash`. Integration with Chaos Mesh for K8s deployments. |
| TLS hot-rebind | `serve_with_shutdown` + reconnect listener so cert rotation does not require rolling restart even under load. |
| Graceful drain | Already in `v0.3.0` for shutdown; `v0.6` adds drain-and-resume for region failover (the local cluster drains tenant traffic to a peer region without losing in-flight transactions). |
| Structured logging | A unified JSON schema across Rust and Kotlin; Vector / Fluent Bit shipper config in `deploy/`. |

Acceptance: a clean disaster-recovery drill — pull the plug on
a region, restore to a peer region from S3 backup at a chosen
HLC, validate every previously-committed transaction is
present.

### 1.4 v0.7 — Developer Experience & Ecosystem <a name="v07"></a>

Make rhizome reachable from every common stack.

| Subsystem | Scope |
| :-------- | :---- |
| Python SDK | Generated from `proto/` + a GraphQL client; `async` / `sync` flavours. `pip install rhizome-client`. |
| Go SDK | Generated stubs + idiomatic helpers. `go get github.com/maxbarsukov/rhizome-go`. |
| Java SDK | Maven / Gradle artifact; coroutine-friendly Kotlin extensions. |
| TypeScript SDK | GraphQL-first via Apollo or urql; protobuf escape hatch. |
| `rhizome-ctl` | The CLI used throughout this documentation. Distributed as a static binary and via container image. |
| Kubernetes operator | CRDs `Rhizome`, `RhizomeShard`, `RhizomeTenant`; controllers implemented with Kubebuilder. Helm chart bundled. |
| Migration tools | Importers from Neo4j (Bolt), JanusGraph (TinkerPop Gremlin), Dgraph (DQL). Progress reporting, resume-after-failure. |
| Docs site | `cargo doc` + `dokka` + an mdBook generated from this `docs/` tree, published on GitHub Pages with every release. |

Acceptance: `pip install rhizome-client` to a working "hello
graph" round-trip in under five minutes on a fresh machine.

## 2. v1.0 — Production GA floor <a name="v10"></a>

The release where rhizome stops describing itself as
"production-ready" and starts being held to a production SLA.
Three themes:

### 2.1 Day-2 operations

Things that distinguish a project from a product:

- **Cluster expansion / contraction** as a single `rhizome-ctl`
  command with progress reporting, abort, and rollback. Internally
  composed of the primitives that already exist (`AddVoter`,
  `AddMember`, shard migration), but presented as one atomic
  operation to the operator.
- **Tenant-scoped maintenance windows.** Drain only one tenant
  while the rest of the cluster keeps serving.
- **Schema-mismatch guards.** Reject a node from joining a
  cluster whose schema version is incompatible with its binary
  version. Right now this is a soft warning.
- **Disk-pressure runbook automation.** The orchestrator's
  anomaly detector can already raise the alarm; v1.0 makes the
  response (compact aggressively, slow ingest, migrate to a
  larger node) a built-in policy rather than a wiki page.
- **`rhizome-ctl explain`** on slow queries — the gateway's
  cost-based optimiser exposes its chosen plan and the rows it
  visited at each stage.

### 2.2 Observability and correctness verification

- **Long-running Jepsen runs in CI.** A continuous Maelstrom
  workload exercises the linearisability claim under partition;
  failures stop a release.
- **Chaos-in-production canary.** Once a week, on a fixed
  schedule, the production chaos API injects a controlled fault
  in a low-traffic shard and the alerting pipeline verifies that
  the fault was detected and recovered within SLO.
- **OpenTelemetry SLO baking.** SLOs from
  [`observability.md`](observability.md#slo) are codified as
  burn-rate alerts; cluster health is one Grafana page away.

### 2.3 Security and compliance hardening

- **SOC 2 Type II** evidence collection wired into the audit log.
- **GDPR data-subject access requests** — a self-service flow
  for the data owner; the response is generated from the audit
  trail.
- **Independent pentest** of the gateway and the metastore;
  findings tracked publicly.
- **HSM-rooted key hierarchy.** The development PKI script is
  replaced by an HSM-signed CA in the production manifest.

### 2.4 Performance stabilisation

- **No more performance regressions.** Every PR runs the
  microbenchmark suite; a regression > 5 % on any cell blocks
  the merge. The CI publishes its own bench dashboard.
- **Tail latency budget**: p99 commit latency under SLO at full
  rated load for 28 days. Anything that breaks this becomes a
  release blocker.
- **Resource accounting** — every gRPC call carries an
  end-to-end CPU and memory tag; cost-per-query is queryable
  per tenant.

### 2.5 Developer experience baseline

- **Stable wire format.** The proto schema is frozen at v1; any
  breaking change requires a v2 namespace, not in-place
  modification.
- **Stable client SDKs.** Same versioning rule — SDK majors
  follow the wire format.
- **Operator quickstart docs reach "10-minute first cluster"**
  on every supported platform (Linux, macOS, common cloud
  managed K8s).

## 3. v1.1 — Expansion <a name="v11"></a>

Once `v1.0` is held to a production SLA, the next horizon is
about reach.

### 3.1 Active-active multi-region

`v0.3.0` supports witness voters in remote regions for
geographic quorum. `v1.1` upgrades this to **active-active**:

- **Region-pinned shards** by tenant policy
  (`@placement(regions: ["us-east-1", "eu-west-1"])`).
- **Bounded-staleness follower reads** in any region, picked by
  the gateway from the nearest follower; staleness window
  configurable per query.
- **Cross-region transactions** with explicit cost accounting —
  the planner exposes the latency premium and refuses to commit
  a cross-region transaction outside the configured budget.
- **Region failover playbook** as an executable runbook:
  one-command region demotion, automated remote-replica
  promotion, traffic shift.

### 3.2 Graph analytics first-class

The current `pathfinder-pete` covers BFS, weighted shortest
path, KNN, and cursor pagination. v1.1 ships a richer analytics
catalogue:

- **PageRank**, **personalised PageRank**.
- **Betweenness** and **closeness centrality**.
- **Connected components** (weakly and strongly).
- **Triangle counting** and **clustering coefficient**.
- **Single-source shortest paths** at scale (Δ-stepping).
- **Diffusion / label propagation** on weighted graphs.

Each is exposed as a GraphQL field with cost-based fallback to
the BSP execution engine for sub-second response; large graphs
run in offline mode and write results back as vertex
properties.

### 3.3 Query-language surface

- **OpenCypher dialect** on the GraphQL endpoint for
  applications migrating from Neo4j.
- **Gremlin compatibility** through a translation layer for
  applications migrating from JanusGraph / TinkerPop.
- **SQL window** on a flat view of the property graph for
  reporting workloads.

### 3.4 Data-model expressiveness

- **Edge multiplicity.** Today an edge is unique on
  `(from, type, to)`. v1.1 supports multi-edges with an explicit
  `edge_id` for applications that need it.
- **Hyperedges** (a single edge connecting three or more
  vertices) for relational workloads that do not fit the
  binary-edge model.
- **Temporal edges** — first-class validity intervals on edges
  for bi-temporal modelling.

## 4. v1.2 — Intelligence <a name="v12"></a>

The autonomy work in v0.5 is reactive (the orchestrator reacts
to load it sees); v1.2 makes it productive (the orchestrator
predicts and pre-positions).

### 4.1 HTAP analytics companion

- A **columnar replica** maintained in lockstep with the row
  store; sub-second analytical queries without affecting the
  transactional workload.
- **DuckDB-compatible read API** so existing analytical
  toolchains plug in.

### 4.2 Change-Data-Capture

- **CDC stream** per tenant with at-least-once delivery, ordered
  by HLC commit timestamp.
- **Kafka and Pulsar sinks** out of the box; pluggable transport.
- **Self-tuning index hints** — the orchestrator suggests
  indexing changes based on observed query patterns.

### 4.3 Search surfaces

- **Full-text search** on string property fields, backed by
  Tantivy.
- **Hybrid search** that combines HNSW vector recall with
  full-text BM25 ranking.

### 4.4 Temporal and semantic layer

- **Bi-temporal queries** (valid-time + transaction-time).
- **Ontology validation** at the schema level — vertex types
  carry semantic constraints that the validator enforces.

### 4.5 Autonomy level 3+

The placement loop, the schema-migration scheduler, and the
maintenance windows all become **goal-driven** rather than
rule-driven: the operator declares an SLO, the orchestrator
arranges the cluster to meet it.

## 5. v1.3+ — Research frontier <a name="v13"></a>

The horizon beyond GA. No commitments here, just the directions
worth exploring once production work is settled.

### 5.1 Formal verification

- **TLA+** specifications of the SSI conflict-graph algorithm,
  the Percolator 2PC, and the deadlock detector — already drafted
  internally; v1.3 publishes them with proofs.
- **Stateright** model-checking of the raft state-machine
  consistency claim, gated on every release.
- **Iris-Rocq** proof of memory safety on the storage hot path.

### 5.2 Confidential computing

- **SGX / TDX / SEV-SNP** runtimes for tenants with regulatory
  requirements that put the host operator out of the trust
  perimeter.
- **Remote attestation** of every node in the cluster, surfaced
  in the audit log.

### 5.3 Federated and privacy-preserving queries

- **Federated query** across multiple independent rhizome
  deployments — a query at deployment A can join graphs that
  live in deployment B, with policy-driven row filtering and
  end-to-end OpenTelemetry tracing.
- **Differential privacy** on aggregation results, with explicit
  per-tenant ε budgets enforced at the gateway.

### 5.4 Edge-first and embedded

- **Embedded rhizome** that runs inside an application process
  for offline-first apps; sync with a hub cluster when the
  network returns.
- **Pluggable storage tier** — replace RocksDB with an alternative
  LSM (Pebble, RocksDB-cloud, a custom log-structured store) at
  compile time.

### 5.5 Hardware acceleration

- **GPU traversal**: a CUDA path for BSP frontier expansion;
  drop-in replacement for the CPU code at large frontier
  sizes.
- **GPU HNSW build**: index construction accelerated on
  consumer-grade GPUs.
- **FPGA inline filtering** for predicate-heavy aggregation
  workloads.

## 6. Cross-cutting quality work <a name="cross"></a>

These items live across every release rather than in any single
milestone.

### 6.1 Supply-chain security

- Reproducible builds with `cargo-vet` on every dependency.
- Sigstore signing on every released artefact.
- SBOM generation as a CI step.
- Vulnerability advisories monitored through `cargo audit`.

### 6.2 Test quality

- A growing **property-based** test suite (`proptest` in Rust,
  `kotest` in Kotlin) for the algorithmic surface (SSI,
  Percolator, deadlock victim selection).
- **Mutation testing** on the transaction manager and the
  raft state machine.
- **Continuous fuzzing** of the gRPC service handlers via
  `cargo-fuzz` and `jazzer` (Java).
- **Chaos-in-CI** as a gating job on every release branch.

### 6.3 Documentation

- The `docs/` tree is regenerated from this repository on every
  release and published to GitHub Pages.
- Every ADR change requires a corresponding update to the file
  that references it.
- A **migration guide** between every consecutive major version
  is part of the release artefacts.

## 7. What this roadmap deliberately omits <a name="omits"></a>

A few items appear on every "graph database roadmap" template
and are intentionally not here:

- **Cypher-as-first-class** instead of GraphQL. The decision to
  go with GraphQL + an optional Cypher dialect (v1.1) is
  intentional — GraphQL has the broader ecosystem and a stricter
  type system; Cypher arrives as a compatibility layer, not a
  replacement.
- **Pluggable storage engines on the request path.** The storage
  engine is a deep dependency of the transaction and traversal
  layers; pluggability there is a research direction (v1.3), not
  a production one.
- **A built-in BI tool.** rhizome ships the data plane and the
  query surface; visualisation belongs to the dedicated tooling
  ecosystem (Apache Superset, Grafana, Metabase) that already
  speaks SQL or GraphQL.
- **Built-in serverless / functions runtime.** Compute next to
  data is appealing but expands the attack surface and the
  operational footprint significantly; not a v1.x goal.

If you read this list and think one of these omissions is the
wrong call for your use case, open a
[GitHub Discussion](https://github.com/maxbarsukov/rhizome/discussions)
— roadmap input is welcome and the omissions list is the
shortest path to a productive disagreement.
