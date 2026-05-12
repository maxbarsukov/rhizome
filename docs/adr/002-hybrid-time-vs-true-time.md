# ADR-002: Hybrid logical clocks plus a TrueTime-style oracle, with commit-wait

**Status:** Accepted.

**Date:** 2026-04-19 (foundation release; the timestamping layer is what
SSI, the deadlock detector, and the 2PC commit path all stand on).

## Context

rhizome promises *external consistency* for serializable transactions:
if transaction A finishes (the client has been acknowledged) before
transaction B starts, then no replica may observe B as having committed
before A. This is strictly stronger than serialisability — it adds the
real-time ordering constraint.

External consistency requires globally meaningful commit timestamps.
A commit timestamp T means "this transaction is ordered after every
transaction with commit timestamp < T". Several timestamping
strategies satisfy that property, with different trade-offs:

1. **Pure Hybrid Logical Clocks (HLC).** Every node carries an HLC
   `(physical_ms, logical_counter)` that is bumped on every message.
   Gives causal order, sufficient for snapshot isolation.
   *Insufficient for external consistency* across multiple keys: two
   transactions that touch disjoint key sets can observe inconsistent
   real-time order even with HLC, because no commit-side wait
   enforces wall-clock alignment.

2. **Google TrueTime.** Returns intervals `[earliest, latest]` around
   the wall clock. Spanner uses these intervals as the transaction
   timestamps themselves and waits at commit time until *real time*
   exceeds the interval's `latest`. Requires specialised hardware
   (GPS plus atomic clocks in every data centre) to keep the interval
   tight enough for production latencies.

3. **HLC plus a TrueTime-style oracle, with commit-wait.** Use HLC for
   the transaction timestamp (preserving the existing MVCC story) and
   call a TrueTime-style oracle to bound the wall-clock skew `ε`. At
   commit time, wait until real time exceeds `commit_ts.physical + ε`
   before ACK'ing the client. The proof of external consistency is
   identical to Spanner's, but the implementation runs on commodity
   NTP/PTP instead of GPS+atomic. CockroachDB-Serializable and
   YugabyteDB-Serializable use this pattern.

4. **Centralised Timestamp Oracle (Percolator / TiKV / TiDB).** A
   single replicated service hands out monotonically increasing
   timestamps; nodes never look at their local wall clock. External
   consistency is trivial because every timestamp comes from one
   source. Single point of contention for every transaction, sensitive
   to network partitions cutting the cluster off from the oracle.

The HLC infrastructure is already pervasive in the storage path —
MVCC keys, idempotency tokens, gossip, repair, snapshot streams all
travel with HLC timestamps. Replacing HLC with another timestamp shape
would touch every layer.

## Decision

Use **HLC + a TrueTime-style oracle + commit-wait**. The oracle is a
Rust trait `TrueTime` with three implementations:

| Implementation | Bound `ε` | When to use |
| :------------- | :-------- | :---------- |
| `NtpTrueTime` (default) | Configurable, ≈ 7 ms default | Any host with disciplined NTP. The shipping default. |
| `PtpTrueTime` (Linux only) | Sub-millisecond against a locked PHC; typically < 1 ms on tuned hardware. | Hosts with `ptp4l` / `phc2sys` running against a grand-master clock. Enabled with `--truetime-source=ptp`. |
| `MockTrueTime` | Caller-controlled | Tests only. `wait_until_past` advances an internal counter instead of sleeping. |

The trait name keeps the literature's umbrella term ("TrueTime API"
for any clock with bounded uncertainty). The implementation is a
hybrid; the name is not.

**Commit-wait.** When a serializable read-write transaction picks
`commit_ts = hlc.now()`, the commit path:

1. Replicates the prewrite + commit through raft (durable across the
   shard's quorum).
2. Calls `truetime.wait_until_past(commit_ts.physical + ε_local)`
   where `ε_local` is the oracle's current uncertainty bound.
3. Acknowledges the client.

The wait is on the coordinator node only. Step 2 blocks the calling
tokio task for `≈ ε` milliseconds; the raft apply on followers is not
gated by it.

**Snapshot reads** consume HLC timestamps directly, without any
commit-wait. The serializability guarantee for reads comes from the
SSI conflict graph (see [ADR-003](003-hybrid-deadlock-detection.md)
isn't quite the right anchor; SSI is covered in
[`docs/transactions.md`](../transactions.md)).

## Consequences

**Positive.**

- External consistency for serializable transactions, identical to
  Spanner's guarantee — without GPS+atomic-clock hardware.
- HLC stays as the canonical wire timestamp; no churn in MVCC,
  idempotency, snapshot, or replication code.
- Per-node `ε`: a cluster can mix NTP-disciplined nodes and PTP-locked
  nodes; commit-wait uses the coordinator's local `ε`, and the proof
  of external consistency requires only `|physical_clock_i(t) - t| ≤
  ε_i` for each node `i`, not a single global bound.
- Decentralised: no logical-leader timestamp oracle to fail over. The
  cluster degrades the way raft degrades — minority side stops
  writing, majority side keeps going.

**Negative.**

- Commit-latency floor of `≈ ε`. On commodity NTP that is ≈ 7 ms; on
  PTP it falls below 1 ms. This is the price every external-
  consistency design pays — Spanner pays the same one with its own
  numbers.
- Operators must monitor clock skew. If the oracle widens its
  interval because NTP service is degraded, commit latency tracks
  upwards. The `rhizome_commit_wait_duration_seconds` histogram is
  the canonical signal.
- `MockTrueTime` is intentionally available in production builds
  (with a `WARN` log on startup) so integration tests can drive the
  commit-wait deterministically without real-time sleeps. An
  operator who runs the cluster on `Mock` by accident will see the
  warning on every node start.

**Neutral.**

- The trait name is `TrueTime` while the algorithm is a hybrid. This
  is documented inline in the module's top-level docstring.

## Alternatives considered

| Alternative | Why not chosen |
| :---------- | :------------- |
| **Pure Google TrueTime.** Use intervals as the transaction timestamps themselves; drop HLC for MVCC. | Same correctness guarantee with significantly larger implementation footprint. MVCC keys, idempotency tokens, gossip, snapshots all carry HLC today; rewriting them to carry intervals is weeks of work for no observable behavioural change. |
| **Pure HLC, no commit-wait.** Use HLC for both timestamps and ordering, no oracle. | Gives causal order. Insufficient for multi-key external consistency: cross-shard transactions can be observed in inconsistent real-time order across replicas. |
| **HLC + read-restart** (CockroachDB default). On read, if a possibly-concurrent commit is observed inside the uncertainty window, restart the transaction. | Gives single-key linearizability, not multi-key external consistency. Read-restart also amplifies abort rate under contention and shifts complexity into client retry loops. |
| **Centralised Timestamp Oracle** (Percolator / TiKV / TiDB pattern). | Single TSO is a logical-leader bottleneck on every transaction; partitions isolating the cluster from the TSO halt new transactions even when local raft groups are healthy. Cross-region RTT enters every transaction start. Incompatible with the decentralised multi-region story this database targets. Right answer for single-region OLTP with no existing HLC; wrong answer here. |

## References

- Corbett et al., *Spanner: Google's Globally-Distributed Database*,
  ACM TOCS 2013 — source of the TrueTime model and the commit-wait
  proof.
- Kulkarni et al., *Logical Physical Clocks and Consistent Snapshots
  in Globally Distributed Databases*, 2014 — HLC paper.
- CockroachDB design doc on *Living Without Atomic Clocks* — explains
  the trade-offs the same decision is making here.
- [`docs/transactions.md`](../transactions.md) — the formal proof of
  external consistency this oracle provides.
- [ADR-003: Hybrid deadlock detection](003-hybrid-deadlock-detection.md)
  — the deadlock probe layer reuses `ε` for its message timeouts.
