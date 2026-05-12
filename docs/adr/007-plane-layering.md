# ADR-007: Plane layering — data plane, metastore, control plane

**Status:** Accepted.

**Date:** 2026-05-07.

## Context

[ADR-005](005-raft-metastore-group.md) introduces a raft group for
cluster metadata (the "metastore") co-located inside `rhizome-node`.
The Kotlin orchestrator already exists and performs the slow-path
deadlock detection, placement decisions, schema authority work, and
other autonomic loops.

This raises a fair architectural question:

> If all state lives in the Rust metastore, why keep a separate
> Kotlin process for policy? Conversely, if the Kotlin orchestrator
> already runs the policy loops, why introduce a Rust metastore at
> all?

The answer is that *state* and *policy* are best separated and given
to the languages that handle each best. This ADR records the layering
that follows from that separation, with explicit names and clear
boundaries.

### Reference architecture: Kubernetes

The same separation is canonical in Kubernetes:

| Kubernetes layer | Role | rhizome analogue |
| :--------------- | :--- | :--------------- |
| `etcd` | Linearizable replicated state store (substrate) | metastore raft group (L2) |
| `kube-apiserver` | Gateway to etcd, validation, watch fan-out | `MetastoreService` gRPC |
| `kube-controller-manager` | Policy loops (deployments, endpoints, …) | Kotlin orchestrator (L3) |
| `kube-scheduler` | Specialised controller for placement | Kotlin orchestrator's placement loop (L3) |
| Admin API / dashboard | External surface | Kotlin gateway (L4) |

The key property of the Kubernetes layering is that **controllers do
not own state**. They read desired-state from etcd through the API
server, compute a diff against observed state, and write the diff
back through the API server. Controllers are stateless; any replica
can take leadership, failover is a lease pickup, not a cold start.

rhizome adopts the same model. "Control plane" means **the policy
layers (L3 + L4) in Kotlin**, not "everything that is not the data
plane". The metastore is its own layer — a substrate on which the
control plane keeps its view of the world.

## Decision

A five-layer taxonomy, with explicit language and process boundaries:

| Layer | Name | Language | Lives in | Responsibility |
| :---: | :--- | :------- | :------- | :------------- |
| **L0** | Per-shard wait state | Rust (`transaxxxtion`) | `rhizome-node` | `LocalWaitGraph`, intra-shard cycle detection, lock-aware reads. |
| **L1** | Distributed probe plane | Rust (`rhizome-node::deadlock`) | `rhizome-node` | CMH initiation, probe forwarding, fast-path victim abort ([ADR-006](006-cmh-probe-algorithm.md)). |
| **L2** | Metastore (replicated state substrate) | Rust (`rhizome-metastore` library, co-located inside `rhizome-node`) | metastore-voter `rhizome-node` instances (3 by default) | Raft, `MetastoreService` gRPC, watch streams, linearizable reads, leader leases. Pure CRUD + pre-condition checks, *no* policy. |
| **L3** | Detection / autonomy policy | Kotlin (`control-plane/orchestrator`) | standalone process, N replicas | Tarjan slow path, `VictimSelector`, cooldown tracking, schema authority, placement (Leiden + NSGA-II), load forecasting, anomaly detection. Stateless; reads / writes via the metastore client. |
| **L4** | Admin & gateway | Kotlin (`control-plane/gateway`) | standalone process | GraphQL endpoint, auth, query planning, sticky transaction routing, observability surface. |

The repository directory `control-plane/` holds L3 + L4 (Kotlin); the
metastore lives in `crates/rhizome-metastore/` (Rust). The word
"control plane" in this documentation always refers to L3 + L4 only.

### Invariants

1. **The Kotlin orchestrator does not own durable state.** Its
   in-memory wait-graph mirror, recent-abort cooldowns, and leader
   lease are caches; the canonical values live in the metastore.
   Restart equals "re-warm the cache from `MetastoreClient::watch`";
   the cluster view is unaffected.
2. **The Rust metastore does not contain policy.** No Tarjan, no
   selectors, no cooldown rules. Only KV CRUD, watches, lease CAS,
   and the pre-condition checks attached to each command.
3. **The fast path (L1) does not depend on L2.** CMH probes are
   peer-to-peer between data-plane nodes; the cross-shard fast path
   keeps working under metastore quorum loss for the lifetime of
   already-established leases.
4. **The slow path (L3) reads only from L2.** The orchestrator never
   reaches into `rhizome-node` for wait-graph state; everything
   arrives through `MetastoreClient::watch("/control/deadlock/wait/")`.
   The metastore is the single source of truth.
5. **Leader election lives in L3, over L2.** Orchestrator replicas
   compete for `/control/leader` through a metastore CAS. The
   winner is the only replica that ticks Tarjan and dispatches
   slow-path aborts.

### What moves from L3 into L2 over time

The orchestrator was historically the place that *also* held state.
With this layering, the state that needs durability and replication
migrates to the metastore:

| State | Where it lives | Why it must be replicated |
| :---- | :------------- | :------------------------ |
| Leader lease | `/control/leader` | Loss of the orchestrator must not lose the lease; followers need to see it expire to take over. |
| Wait-graph snapshots | `/control/deadlock/wait/{shard}` | New leader must inherit the wait graph that drove the previous leader's decisions; no cold start. |
| Recent aborts cooldown | `/control/deadlock/aborts/{tx}` | Avoids a re-elected leader re-aborting a transaction already aborted by the previous leader. |
| Schema versions | `/control/schema/{version}` | Schema migrations need durable history. |
| Shard map | `/control/shards/{shard_id}` | Hot path for the gateway's CBO; the metastore answers `shard for vertex X`. |
| Node membership | `/control/nodes/{node_id}` | Replaces ad-hoc service discovery. |

Policy code (Tarjan, `VictimSelector`, placement heuristics, load
models) stays in Kotlin. Pure functions; easy to test, easy to
evolve, easy to swap.

## Consequences

**Positive.**

- **Symmetry with Kubernetes.** Readers familiar with the K8s
  layering recognise the pattern immediately; the conceptual cost of
  understanding the architecture is low.
- **Stateless Kotlin replicas.** Failover is a lease pickup; any
  replica can serve. No cold start, no warm-up window where
  detection is paused.
- **Decoupled change cadence.** Policy code evolves with the
  business — new victim heuristics, new placement models, new
  autonomy strategies. The metastore's API surface stays stable
  because it has no policy in it.
- **Each language plays to its strengths.** Rust handles raft,
  storage, and low-latency invariants. Kotlin handles GraphQL,
  business logic, and the ML / autonomy ecosystem.
- **Tests do not have to know about the other layer.** L3 tests
  use a mocked `MetastoreClient`. L2 tests have no Kotlin
  dependency at all. L1 tests (probe-handling) are independent of
  both.

**Negative.**

- **Two languages, two toolchains.** The CI matrix carries this
  cost permanently. Mitigated by the fact that the gRPC boundary is
  the only contract that crosses it, and that contract is
  protobuf-defined.
- **gRPC hop on every policy read.** A Tarjan tick is a
  `readPrefix("/control/deadlock/wait/", linearizable=true)` round
  trip — roughly 3–5 ms including the metastore's `ReadIndex`. Fine
  for the slow path's 200 ms tick budget.

**Neutral.**

- The L3 / L4 process boundary is conventional, not enforced. A
  small deployment can co-locate the orchestrator and gateway in
  the same JVM; a large deployment runs them as separate
  Deployments. The Gradle build supports both.

## Alternatives considered

| Alternative | Why not chosen |
| :---------- | :------------- |
| **Migrate all policy into Rust; remove Kotlin entirely.** | Concentrates everything in one crate (`rhizome-metastore` would grow to hold raft + state + Tarjan + placement + autonomy). Loses single-responsibility. Forfeits the JVM ML / GraphQL ecosystem that the autonomy and gateway layers lean on. Breaks the Kubernetes-symmetric layering this ADR is built on. |
| **Keep state inside the orchestrator, no Rust metastore.** | Already rejected at the [ADR-005](005-raft-metastore-group.md) level — external etcd dependency, cold start on failover, two consensus primitives in the stack. |
| **Duplicate the Tarjan policy in Rust so the data plane can run it without Kotlin.** | This is not an alternative — it *is* the architecture: CMH fast path lives in Rust ([ADR-006](006-cmh-probe-algorithm.md)), Tarjan slow path lives in Kotlin. The hybrid was already adopted in [ADR-003](003-hybrid-deadlock-detection.md). |

## References

- [ADR-001: Tech decisions](001-tech-decisions.md) — the Rust /
  Kotlin split this layering is the natural endpoint of.
- [ADR-003: Hybrid deadlock detection](003-hybrid-deadlock-detection.md)
  — the architectural motivation for separating fast-path detection
  in Rust from slow-path detection in Kotlin.
- [ADR-005: Raft metastore group](005-raft-metastore-group.md) —
  L2's process boundary.
- *Kubernetes Architecture* documentation, kubernetes.io —
  the reference layering this ADR mirrors.
