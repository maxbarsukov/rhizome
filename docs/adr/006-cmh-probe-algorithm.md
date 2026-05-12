# ADR-006: Chandy–Misra–Haas probes with cost-on-probe payload

**Status:** Accepted.

**Date:** 2026-05-07.

## Context

[ADR-003](003-hybrid-deadlock-detection.md) commits to a hybrid
deadlock-detection architecture. The fast path is decentralised,
edge-chasing, and must detect a cross-shard cycle in single-digit
milliseconds. This ADR records the specific probe algorithm.

Requirements:

| Requirement | Why |
| :---------- | :-- |
| Detect a cross-shard cycle in `< 50 ms p95` | Fast-path latency budget; the slow Tarjan path is the ≈ 400 ms backstop. |
| No central coordinator | The fast path must keep working when the orchestrator is unhealthy. |
| Inspectable cycles | Operators must see the full cycle path in logs and traces — "T₁ → T₂ → T₃ → T₁" — for postmortem and live debugging. |
| Cost-aware victim selection in one round-trip | The initiator must have enough information to run the deterministic `VictimSelector` ([ADR-004](004-deterministic-victim-selection.md)) without a second RPC for cost data. |
| Composes with `LocalWaitGraph` | The fast path walks the per-shard wait-for graph already maintained by the transaction manager; it does not need its own data structure. |

### Algorithm landscape

The literature on distributed deadlock detection is well populated.
Two algorithms dominate textbook treatments:

| Algorithm | Year | Style | Probe state |
| :-------- | :--- | :---- | :---------- |
| **Chandy–Misra–Haas (CMH)** | 1983 | Edge-chasing probe with explicit path | O(cycle length) per message |
| **Mitchell–Merritt (MM)** | 1984 | Public/private label propagation | O(1) per message |

Three other families exist (Sinha–Natarajan priority probes, Obermarck
path-pushing, Roesler–Burkhard diffusing computation) but each carries
constraints that make it a worse fit for this stack — Sinha–Natarajan
requires a total order on transaction IDs the HLC does not provide,
Obermarck is batch-oriented and semantically equivalent to the Tarjan
slow path, and Roesler–Burkhard's termination detection is more
elaborate than the latency budget allows for.

The substantive comparison is **CMH vs MM**.

## Decision

Use **Chandy–Misra–Haas** with an **extended probe payload** that
carries the cost vector of every hop. The initiator computes the
deterministic victim selection on the returned probe.

### Probe wire format

```protobuf
message DeadlockProbe {
  uint64 initiator_tx = 1;     // CMH's `i`
  uint64 seq = 2;              // monotonic per-initiator; deduplication key
  uint32 ttl = 3;              // hop count limit; default 64
  repeated TxCostHop path = 4; // cycle path as it grows
  uint64 sent_at_hlc = 5;      // initiator's HLC at send; used for latency metrics
}

message TxCostHop {
  uint64 tx_id = 1;
  uint64 shard_id = 2;
  uint32 op_count = 3;
  uint64 started_ms = 4;
}
```

### Per-node state

```rust
pub struct ProbeDedup {
    // (initiator_tx, seq) -> expire_at_ms
    seen: HashMap<(TxId, u64), u64>,
    entry_ttl_ms: u64,           // default 2000
}
```

`ProbeDedup::observe(initiator, seq, now)` returns `Fresh` on first
arrival, `Duplicate` on every subsequent arrival until `entry_ttl_ms`
has passed.

### Forwarding rules

For a probe arriving at shard `S` with the last hop pointing at
transaction `t_recv`:

1. If `t_recv == initiator_tx` and `path.len() >= 2` → the initiator
   has its probe back → **cycle detected**, hand `path` to
   `on_cycle_detected`.
2. Otherwise, look up `t_recv`'s out-edges in the local
   `LocalWaitGraph`. For each `holder_tx`:
   - Same shard → recurse, appending the `TxCostHop` for `holder_tx`
     locally.
   - Different shard → emit a `DeadlockProbe` to `holder.shard_id`
     with the appended hop.
3. If `ttl == 0` or no out-edges exist → drop the probe (no cycle on
   this path).

### Cycle handling at the initiator

```rust
fn on_cycle_detected(probe: DeadlockProbe) {
    let cycle: Vec<TxId> = probe.path.iter().map(|h| h.tx_id).collect();
    let costs: HashMap<TxId, TxCost> = probe.path
        .iter()
        .map(|h| (h.tx_id, TxCost {
            op_count: h.op_count,
            started_ms: h.started_ms,
        }))
        .collect();
    // The same deterministic selector used by the Kotlin slow path.
    if let Some(victim) = VictimSelector::pick(&cycle, &costs, now_ms()) {
        tx_manager.poison(victim, PoisonReason::DeadlockAbort { cycle });
    }
}
```

The initiator only poisons locally; it does *not* fan an `Abort` out
to other shards. The cross-shard abort propagates lazily through 2PC
— a prepare on any participating shard will see the poisoned local
slot and abort the whole cross-shard transaction. This minimises
wire traffic on the hot fast path.

### Initiation condition

A probe is launched **only** when `LocalWaitGraph::add_edge(waiter,
holder)` reports a `CrossShardWait`. Intra-shard waits are handled
by the local-only fast path that has always been there; CMH carries
zero traffic for them.

### Parameters

| Parameter | Default | Why |
| :-------- | :------ | :-- |
| Probe TTL (hops) | 64 | Deeper than any realistic cycle length; guards against malformed graphs. |
| Probe RTT timeout | 100 ms | Twice the `< 50 ms p95` budget; the Tarjan slow path covers timed-out probes. |
| Dedup entry TTL | 2000 ms | ≈ 20× probe RTT; survives partition / reconnect race windows. |
| Max outstanding probes per initiator | 16 | Cap on a runaway probe storm under a bug. |

### Non-convergence

A probe that does not return inside the RTT timeout is silently
dropped. The next Tarjan slow-path tick (≤ 200 ms later) will catch
the cycle if it still exists. A probe that returns to an initiator
whose transaction has already been aborted is a no-op.

## Consequences

**Positive.**

- **Cycle inspectability.** Every detection logs the full path —
  shard ids, transaction ids, op counts, ages. Diagnostics rarely
  need anything else.
- **Single round-trip detection + selection.** No follow-up RPC to
  collect cost data; the probe already carries it. The fast-path
  detection-to-abort latency stays at one peer-to-peer round-trip
  per cycle.
- **Native fit with `LocalWaitGraph`.** No parallel data structure
  to keep in sync. A forward step is a lookup in the structure the
  transaction manager already maintains.
- **Structural detection.** CMH detects a cycle if and only if one
  existed at the time of the traversal. Ghost detections require a
  specific race (cycle dismantled mid-probe), handled by the
  initiator's re-check before poisoning.
- **No clock skew sensitivity.** The algorithm reasons about graph
  structure, not numeric labels; the bounded ε from
  [ADR-002](002-hybrid-time-vs-true-time.md) does not enter the
  correctness argument.

**Negative.**

- **Heavier probe payload.** A 3-hop probe is roughly 120 bytes
  versus 8 for the Mitchell–Merritt label. The bandwidth budget on
  the cross-shard control plane swallows this without noticing — the
  probe rate is upper-bounded by cross-shard wait creation, which is
  units per second on typical workloads.
- **Duplicate detection work between fast and slow paths.** Both
  paths walk the same cycle, with a short drift window. Idempotent
  abort + deterministic selection make this benign (see
  [ADR-004](004-deterministic-victim-selection.md)).

**Neutral.**

- The protocol is **purely additive** at the proto level. A peer
  that does not implement `DeadlockService.Probe` returns
  `Unimplemented`; the initiator falls back to the slow path
  without losing correctness. This is what makes mixed-version
  rolling upgrades safe.

## Alternatives considered

| Alternative | Why not chosen |
| :---------- | :------------- |
| **Mitchell–Merritt public/private labels.** O(1) per message, elegant invariants. | Loses cycle inspectability — operators cannot see *which* cycle, only that one exists. Forces a second RPC to collect cost data, breaking the single-round-trip property. Requires a parallel state structure outside `LocalWaitGraph`. |
| **Sinha–Natarajan priority probes.** Lighter probe traffic on deep chains. | Requires a total order on transaction IDs; HLC + nonce TxIDs do not give that natively. |
| **Obermarck path-pushing.** Periodic exchange of accumulated paths. | Batch-style — semantically equivalent to the centralised Tarjan slow path. Adds no new property at the fast layer. |
| **Roesler–Burkhard diffusion.** Diffusing computation with termination detection. | Far more elaborate termination detection than the latency budget allows; benefit (lower message count) does not pay for the complexity. |

## References

- Chandy, Misra, Haas, *Distributed Deadlock Detection*, ACM TOPLAS,
  1983 — the algorithm chosen by this ADR.
- Mitchell, Merritt, *A Distributed Algorithm for Deadlock Detection
  and Resolution*, PODC, 1984 — the rejected alternative.
- Knapen, Naumowicz, *A short survey of deadlock detection
  algorithms*, 1996 — the broader landscape context.
- [ADR-003: Hybrid deadlock detection](003-hybrid-deadlock-detection.md)
  — the architecture this probe lives inside.
- [ADR-004: Deterministic victim selection](004-deterministic-victim-selection.md)
  — the selector that consumes the probe's cost vector.
- `transaxxxtion::deadlock::probe` — the Rust implementation.
