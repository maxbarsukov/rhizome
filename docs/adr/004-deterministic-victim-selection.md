# ADR-004: Deterministic victim selection without distributed CAS

**Status:** Accepted.

**Date:** 2026-05-07.

## Context

[ADR-003](003-hybrid-deadlock-detection.md) runs two cross-shard
deadlock detectors in parallel:

- **Fast path (CMH).** A probe initiator sees the cycle path and
  picks a victim from it.
- **Slow path (Tarjan).** The orchestrator sees a merged global
  view and picks a victim from it.

Both paths can fire on the same cycle. If they pick *different*
victims, two transactions in the cycle are aborted instead of one
— a liveness win (the cycle is definitely broken) but a needless
abort of one transaction.

A textbook fix is **distributed compare-and-swap**: keep a
"victim slot" keyed by cycle hash in a linearizable KV store
(etcd or the metastore raft group), and have both paths CAS into
it before they abort. The losing CAS sees the slot occupied and
becomes a no-op.

That fix is correct. It is also expensive: every abort takes a
quorum write through a consensus group, putting the deadlock-
resolution path on top of consensus latency, and making the fast
path's "decentralised" property false.

There is a cheaper, equally correct, approach — if two structural
invariants already hold:

1. **`TxManager::poison(tx_id)` is idempotent.** A second call with
   the same `tx_id` is a no-op. The implementation in
   `crates/transaxxxtion/src/manager.rs` is single-line: check the
   poisoned flag, set it if absent, return.
2. **Both paths can compute the same pure function over the same
   inputs.** If a deterministic `VictimSelector(cycle, costs)` is
   shared by Rust (fast path) and Kotlin (slow path), and both
   evaluate it on identical inputs, they pick the same victim.

When both invariants hold, the failure mode is bounded:

- *Same snapshot* → same victim → one abort. (Common case.)
- *Drifted snapshot* → up to two victims, both aborts are no-ops
  via idempotency → cycle definitely broken, at most one excess
  abort. (Edge case during partition healing or slow propagation.)

That worst case is strictly better than the CAS approach in the
common case, and no worse than CAS in any case.

## Decision

Use a **shared deterministic VictimSelector function + idempotent
abort**, and explicitly do not use distributed CAS for deadlock
resolution.

### Normative selector formula

```rust
fn pick_victim(
    cycle: &[TxId],
    costs: &HashMap<TxId, TxCost>,
    now_ms: u64,
) -> Option<TxId> {
    cycle.iter()
        .filter_map(|tx| costs.get(tx).map(|c| (*tx, c)))
        .map(|(tx, c)| {
            let age = now_ms.saturating_sub(c.started_ms);
            let score = (c.op_count as u128) * (age as u128);
            (tx, score)
        })
        .min_by(|(t1, s1), (t2, s2)| {
            s1.cmp(s2).then_with(|| t1.0.cmp(&t2.0))
        })
        .map(|(tx, _)| tx)
}
```

The Kotlin implementation lives in
`control-plane/orchestrator/src/main/kotlin/io/rhizome/orchestrator/deadlock/VictimSelector.kt`
and computes the same value bit-for-bit.

### Cross-implementation spec test

Both implementations are validated against the same JSON fixture
checked into the repository (path TBD; the contents are
exhaustive over: typical case, ties on score, ties on tx_id,
singleton cycle, empty cost map, partial cost map). The Rust test
in `transaxxxtion::deadlock::selector_tests` and the Kotlin test
in `VictimSelectorTest` parse the same file and assert equality
with the `expected` field.

Any future change to the formula must update the fixture, which
forces a co-ordinated change to both implementations.

### Idempotency contract

The following operations are documented as idempotent and may be
called multiple times with the same arguments without changing
state after the first call:

- `TxManager::poison(tx_id, reason)` — second call is a no-op
  when the slot is already poisoned.
- `Transaction::abort(&engine)` — the underlying RocksDB
  operations (`CF_LOCKS` delete, `CF_MVCC` tombstone) are
  idempotent.
- `RhizomeService::AbortTx` gRPC method — returns `Ok` on
  repeated calls.

These invariants are part of the public contract; any change
requires a new ADR.

### Local victim cooldown

Each detector keeps a small **in-process** `recent_aborts:
HashMap<TxId, Instant>` to suppress probe replays of the same
cycle within the cooldown window (default 5 s). The cooldown is
not synchronised between paths — drift between them is benign
because of idempotent abort.

## Consequences

**Positive.**

- The deadlock-resolution path stays decentralised. The fast path
  is purely peer-to-peer over `DeadlockService.Probe`; it does
  not depend on the metastore or on the Kotlin orchestrator being
  reachable.
- Latency floor for the fast path stays at the probe round-trip
  (≈ 5 ms on a 3-shard cycle), not the consensus quorum write.
- The same selector formula on both sides means cycle-resolution
  decisions are reproducible — a postmortem can run the formula
  against the recorded inputs and arrive at the same victim.

**Negative.**

- The "at most two victims per cycle" property requires careful
  metric monitoring. `deadlock_double_victims_total` should stay
  below 5 % of `deadlock_aborts_total` in healthy operation;
  significantly higher means the two paths see drifted snapshots
  often enough that distributed CAS might be reconsidered.
- Any optimisation of the selector formula must preserve
  determinism. Read the cost map into a local snapshot before
  feeding it to the selector; do not let a concurrent update of
  `op_count` change the inputs mid-evaluation.

**Neutral.**

- The selector is a pure function — easy to unit-test, easy to
  audit, and easy to re-evaluate in a postmortem against the
  recorded inputs.

## Alternatives considered

| Alternative | Why not chosen |
| :---------- | :------------- |
| **etcd CAS on a `deadlock/victim/{cycle_hash}` key** with TTL. | Puts etcd on the critical path for every abort. Adds 5-10 ms quorum-write per abort. High write rate on short-lived TTL keys is an etcd anti-pattern (compaction pressure, watch fan-out). |
| **Metastore-raft CAS** via a `ClaimVictim` proposal. | Same latency hit (one raft round-trip per abort). Puts the fast path on the metastore's availability, defeating the decentralisation goal of [ADR-003](003-hybrid-deadlock-detection.md). |
| **Single-authority detection** — drop one of the two paths so no arbitration is needed. | Already rejected at the [ADR-003](003-hybrid-deadlock-detection.md) layer: the hybrid is what gives both sub-10 ms latency and an audit-trail backstop. Removing either path forfeits one of those properties. |
| **Initiator-biased selection** (the probe initiator always aborts itself). | Loses cost-awareness — the cheapest abort is rarely the initiator. Wastes work. |

## References

- [ADR-003: Hybrid deadlock detection](003-hybrid-deadlock-detection.md)
  — the dual-path architecture this selector arbitrates between.
- [ADR-005: Raft metastore group](005-raft-metastore-group.md) — the
  metastore is **not** on the deadlock-resolution path, by design.
- [ADR-006: CMH probe algorithm](006-cmh-probe-algorithm.md) — the
  probe carries the cost vector that the selector consumes.
- `transaxxxtion::deadlock::victim` — Rust implementation.
- `io.rhizome.orchestrator.deadlock.VictimSelector` — Kotlin
  implementation.
