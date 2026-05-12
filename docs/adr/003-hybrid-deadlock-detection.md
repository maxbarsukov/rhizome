# ADR-003: Hybrid deadlock detection — CMH fast path with a Tarjan backstop

**Status:** Accepted.

**Date:** 2026-05-07 (transactions release).

## Context

Cross-shard transactions need cross-shard deadlock detection. A wait
cycle that spans two shards — `tx_A` on shard 1 waits on a lock held
by `tx_B` on shard 2, which in turn waits on a lock held by `tx_A` on
shard 1 — cannot be detected locally, and the participants cannot
make progress until something breaks the cycle.

A distributed deadlock detector has to balance four properties:

1. **Detection latency.** Once a cycle exists, how quickly do we
   notice and abort a victim? Milliseconds beats seconds for OLTP-shape
   workloads.
2. **Cost-aware victim selection.** The abort should hit the
   transaction whose rollback wastes the least work — typically the
   one with the smallest `op_count × age` product.
3. **Decentralisation.** The data plane should keep detecting and
   resolving local-to-the-cluster cycles even if the control plane is
   unhealthy.
4. **Auditability.** "Was there a cross-shard cycle at 14:32?" should
   have a definitive answer, both for incident postmortems and for
   continuous metric collection.

No single classical algorithm wins on all four.

| Algorithm | Latency | Cost-aware victim | Decentralised | Audit trail |
| :-------- | :------ | :----------------- | :------------ | :---------- |
| Centralised snapshot + Tarjan SCC | Hundreds of ms (snapshot tick + SCC + abort RTT) | Yes — global view sees all costs | No — needs a control-plane process | Yes — natural fit for centralised logging |
| Chandy–Misra–Haas (edge-chasing probes) | Single-digit ms (probe RTT × cycle length) | Hard — initiator only sees its own probe path | Yes — purely peer-to-peer | No — probes terminate at the initiator; no central record |
| Mitchell–Merritt public/private labels | Ms-level | No — abort is initiator-biased | Yes | No |

This document records the hybrid that wins on all four.

## Decision

Run two cross-shard detectors **simultaneously**, plus the intra-shard
detector that has always been there:

```
Layer 0 — LocalWaitGraph (per-shard, Rust, transaxxxtion crate)
    Intra-shard wait cycles -> poison(tx) immediately.

Layer 1 — CMH fast path (per-shard, Rust)
    A shard sees a wait edge leaving the shard. It issues a probe
    carrying (initiator, seq, ttl, [TxCostHop]). The probe is
    forwarded along the wait chain. When it returns to the initiator,
    a deterministic VictimSelector runs on the full cycle path and
    issues an idempotent Abort.
    Detection latency: a few ms on a 3-shard cycle.

Layer 2 — Tarjan backstop (Kotlin orchestrator)
    Every node pushes its LocalWaitGraph snapshot to the orchestrator
    (default 200 ms tick). The orchestrator merges them into a
    GlobalWaitGraph, runs Tarjan's SCC algorithm, and issues an
    Abort if it finds a cycle the fast path missed.
    Detection latency: 400 ms - 1 s.

Arbiter (see ADR-004)
    Both paths use the same deterministic VictimSelector formula.
    TxManager.poison(tx_id) is idempotent, so a double-abort from
    both paths is a no-op.
```

The two paths are not redundant — they cover different failure modes:

- The **fast path** catches the common case in milliseconds. It is
  fully decentralised; a partition isolating the control plane does
  not stop it.
- The **slow path** catches probes that were dropped, lost to TTL
  exhaustion, or never sent (because the wait stayed under the
  `initiate_threshold_ms`). It is also the audit trail.

### Probe payload

The CMH probe carries the cost vector of every hop it traverses, so
the deterministic selector at the initiator has everything it needs to
pick the same victim the orchestrator's Tarjan pass would pick:

```protobuf
message DeadlockProbe {
  uint64 initiator_node_id = 1;
  uint64 seq = 2;
  uint32 ttl_hops = 3;
  repeated TxCostHop path = 4;
}

message TxCostHop {
  uint64 tx_id = 1;
  uint32 op_count = 2;
  int64 started_ms = 3;
  uint32 shard_id = 4;
}
```

See [ADR-006](006-cmh-probe-algorithm.md) for the choice of CMH over
Mitchell–Merritt.

### Default parameters

| Parameter | Default | Why |
| :-------- | :------ | :-- |
| `probe.initiate_threshold_ms` | 50 ms | A wait must persist longer than this before it triggers a probe; otherwise the short-lived wait floods the network. |
| `probe.ttl_hops` | 16 | Covers any realistic cycle length; guards against livelock on a malformed graph. |
| `probe.dedup_cache_ttl_ms` | 2000 ms | At least `probe_RTT × ttl_hops`; long enough to deduplicate a probe traversing every hop. |
| `orchestrator.report_tick_ms` | 200 ms | The cadence at which nodes push wait-graph snapshots to the orchestrator. |
| `orchestrator.cycle_scan_tick_ms` | 200 ms | The cadence at which the orchestrator re-runs Tarjan. |
| `arbiter.victim_cooldown_ms` | 5000 ms | After an abort, the same transaction id is not chosen as victim again. Gives time for the cycle to drain from the graph. |

### Invariants

- **Safety.** A transaction inside a cycle is eventually `poison`-ed
  and responds `VictimOfDeadlock` to the client. A transaction not
  in any cycle is never poisoned (both paths use the same
  cycle-membership test before victim selection).
- **Liveness.** Every cycle is resolved within
  `min(fast_path_latency, slow_path_latency)`. With both paths
  healthy this is ≤ 10 ms. With the slow path unreachable (control
  plane partitioned) it is ≤ probe TTL × hop RTT. With both paths
  failed (extremely degraded) the lock TTL is the ultimate safety
  net.
- **Idempotency.** `TxManager.poison(tx_id)` is idempotent — a second
  call with the same `tx_id` is a no-op. This is the foundation of
  the "no distributed CAS" property in [ADR-004](004-deterministic-victim-selection.md).
- **Cost-awareness on both paths.** The fast path carries
  `TxCostHop` in the probe payload; the slow path reads cost data
  from the merged `GlobalWaitGraph`. The same formula produces the
  same victim from either input.

## Consequences

**Positive.**

- Sub-10 ms detection in the common case, with a hundreds-of-ms
  safety net behind it.
- Cross-shard cycles continue to be detected even when the Kotlin
  orchestrator is unhealthy — the fast path is purely peer-to-peer
  over `DeadlockService.Probe`.
- The slow path doubles as an audit trail: the orchestrator records
  every cycle it detects, with timestamps and victim selection, for
  postmortem analysis.
- Both paths converge on the same victim by construction, so
  double-aborts are a no-op rather than a correctness hazard.

**Negative.**

- More moving parts: an additional gRPC method (`Probe`), an
  additional state machine in the Rust transaction manager, an
  additional dedup cache. Carries its own test surface — unit,
  integration, and chaos scenarios for partition cases.
- Possible double-abort during partition healing. The idempotent
  abort handles correctness; an extra metric
  (`deadlock_double_aborts_total`) tracks the rate for visibility.
- Two latency distributions to monitor (`deadlock_detection_latency_seconds{path="fast|slow"}`)
  rather than one. The trade-off is worth it — they tell different
  stories.

**Neutral.**

- The fast path's probe protocol is independent of the metastore. It
  uses peer-to-peer gRPC over the same mTLS material the rest of the
  cluster uses; no consensus group is on the deadlock-resolution path.

## Alternatives considered

| Alternative | Why not chosen |
| :---------- | :------------- |
| **Tarjan-only (centralised snapshot)**. Drop the CMH layer; rely on the orchestrator's slow path alone. | Detection latency floor of 400 ms - 1 s. Cross-shard cycles persist that long while every participating transaction holds locks. Loses the decentralisation property — control-plane outage means no cross-shard detection. |
| **CMH-only (no orchestrator backstop)**. Drop the slow path; rely on probes alone. | Loses the audit trail and the safety net for dropped probes / TTL exhaustion. Hard to compute cluster-wide false-positive rate without a ground truth. |
| **CMH with peer-to-peer fan-out**. Send the `Abort` directly to peers via gossip; bypass the orchestrator entirely. | Loses the centralised audit log without making the fast path measurably faster. Forces every node to maintain a global view of which shards hold a victim's locks. |
| **Mitchell–Merritt public/private labels** for the fast path instead of CMH probes. | Elegant on the wire (automatic dedup via monotonic labels) but loses cycle-path visibility in logs and integrates poorly with cost-on-probe. See [ADR-006](006-cmh-probe-algorithm.md). |

## References

- Chandy, Misra, Haas, *Distributed Deadlock Detection*, ACM TOPLAS
  1983 — the edge-chasing algorithm the fast path implements.
- Mitchell, Merritt, *A Distributed Algorithm for Deadlock Detection
  and Resolution*, PODC 1984 — the alternative public/private labels
  algorithm.
- Tarjan, *Depth-first search and linear graph algorithms*, SIAM 1972
  — the SCC algorithm the slow path uses.
- [ADR-004: Deterministic victim selection](004-deterministic-victim-selection.md)
  — the shared selector formula that lets both paths agree on the
  same abort without a distributed CAS.
- [ADR-005: Raft metastore group](005-raft-metastore-group.md) — the
  replicated wait-graph is one of the values held in the metastore.
- [ADR-006: CMH over Mitchell–Merritt](006-cmh-probe-algorithm.md) —
  why CMH is the right probe protocol for the fast path.
- [`docs/transactions.md`](../transactions.md) §4 — worked examples,
  including a 3-shard cycle traced through both paths.
