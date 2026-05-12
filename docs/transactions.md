# Transactions

This document covers the transaction stack end-to-end: the guarantees,
the time model, the isolation algorithms, the two-phase commit, the
deadlock detector, and the failure recovery rules. For the
architectural overview see [`architecture.md`](architecture.md); for
the decision-level rationale see [`adr/`](adr/).

## Table of contents

1. [Guarantees and the client contract](#guarantees)
2. [The transactional stack](#stack)
3. [Time in a distributed system](#time)
   1. [Hybrid logical clocks](#hlc)
   2. [TrueTime oracle and commit-wait](#truetime)
4. [Snapshot Isolation](#si)
5. [Serializable Snapshot Isolation](#ssi)
6. [Percolator-style two-phase commit](#percolator)
7. [Transaction lifecycle](#lifecycle)
8. [Distributed deadlock detection](#deadlock)
9. [Failure recovery](#failures)
10. [Formal correctness arguments](#correctness)
11. [Worked examples](#examples)

---

## 1. Guarantees and the client contract <a name="guarantees"></a>

rhizome offers three isolation levels, selected explicitly at
transaction start (`Rhizome.BeginTx(isolation: …)`):

| Level | Read semantics | Write semantics |
| :---- | :------------- | :-------------- |
| `READ_COMMITTED` | Every read sees the last committed snapshot. | Writes block only on write-write conflicts. |
| `SNAPSHOT` | Every read sees the snapshot at `start_ts`. | Writes are permitted in the absence of a write-write conflict. |
| `SERIALIZABLE` | Snapshot at `start_ts` (same as `SNAPSHOT`). | Additionally, the SSI conflict graph is tracked; one participant of a dangerous structure is aborted. |

The default level is `SERIALIZABLE`. `SNAPSHOT` matches PostgreSQL's
default before 9.1 and is the right answer when the application can
tolerate write-skew anomalies. `READ_COMMITTED` is the cheapest level
and is intended for analytical or append-only workloads.

In addition to isolation, the system guarantees:

- **Atomicity.** A transaction commits in full or rolls back in
  full; no intermediate state is visible to external readers, even
  if the coordinator fails at an arbitrary point.
- **Durability.** Once `CommitTx` returns `ok`, every effect of the
  transaction is durably committed in the raft log of every shard
  it touched; subsequent node or network failures cannot lose them.
- **External consistency** (in the sense of Corbett et al., 2013).
  If transaction `T₁` committed in real time before `T₂` started,
  then in any serial equivalent of the execution `T₁` precedes
  `T₂`. This is strictly stronger than per-object linearisability;
  it orders *transactions*, not objects.
- **Graph integrity.** Creating an edge `u → v` inside a transaction
  atomically checks that `u` and `v` exist in the same snapshot; a
  concurrent vertex deletion in another transaction causes one of
  the two to abort (which one depends on the isolation level).

Some boundaries are deliberately not crossed:

- Linearisability of *individual operations* is not exposed as a
  separate API; every operation goes through a transactional
  wrapper at the minimum-sufficient isolation level
  (`READ_COMMITTED` for "raw" reads).
- Time-travel reads through `vertex(id, at: ts)` are valid inside
  the MVCC retention window (seven days by default,
  per-tenant-configurable). Reads outside the window return a
  typed `OutOfRetention` error rather than a partial result.

---

## 2. The transactional stack <a name="stack"></a>

A request hits the transaction layer through four conceptual stages:

```
+-------------------------------------------------------------+
| Gateway (Kotlin)                                            |
|   * Parses GraphQL, validates the schema                    |
|   * Resolves shard - routes the gRPC call to the leader     |
|   * Sticky tx routing - keeps a session on its home node    |
+-------------------------------------------------------------+
                              | rhizome.v1.Rhizome (mTLS)
                              v
+-------------------------------------------------------------+
| rhizome-node :: services                                    |
|   * TxRegistry: HashMap<TxId, Transaction>                  |
|   * Lifecycle: BeginTx / CommitTx / AbortTx                 |
|   * Per-handler tx-aware and tx-less paths                  |
+-------------------------------------------------------------+
                              | in-process call
                              v
+-------------------------------------------------------------+
| transaxxxtion :: TxManager / Transaction                    |
|   * SSI tracker (ConflictGraph)                             |
|   * Percolator 2PC (Prepare / Commit / Abort)               |
|   * LocalWaitGraph (Chandy-Misra-Haas probe initiator)      |
|   * TrueTime oracle + commit-wait                           |
+-------------------------------------------------------------+
                              | engine API
                              v
+-------------------------------------------------------------+
| bedrock :: BedrockEngine                                    |
|   * CF_VERTICES_LATEST, CF_MVCC_VERTICES                    |
|   * CF_EDGES_*, CF_MVCC_EDGES_*                             |
|   * CF_LOCKS  (Percolator lock CF)                          |
|   * CF_WRITE  (Percolator write CF / commit pointer)        |
+-------------------------------------------------------------+
                              | raft propose
                              v
+-------------------------------------------------------------+
| clockwork-ferryman :: RaftNode                              |
|   * Log appends, replication, snapshot install              |
|   * Apply through BedrockStateMachine                       |
+-------------------------------------------------------------+
```

Key boundaries:

- **`TxRegistry` lives on a single node.** A session is pinned to
  the node where it began; the gateway's sticky router enforces
  this on every subsequent call. Long-running transactions never
  hop between nodes.
- **`TxManager` is process-local but stateless across restarts.**
  Anything that must survive a node restart lives in `bedrock`
  behind raft.
- **`Transaction` is a per-session buffer.** It carries
  `start_ts`, the read set, the write set, the local wait graph,
  and the chosen isolation level. On `CommitTx`, it hands its
  write set to `TxManager`, which runs the Percolator phases.

---

## 3. Time in a distributed system <a name="time"></a>

### 3.1 Hybrid logical clocks <a name="hlc"></a>

A hybrid logical clock (Kulkarni et al., 2014) is a pair
`(physical, logical)` where `physical` is the millisecond wall
clock and `logical` is a tie-breaking counter within the same
millisecond. On every message send/receive the local HLC is bumped
by the rule:

```
hlc' = case
  | now      > max(hlc, hlc_rcv).physical : (now, 0)
  | hlc      >= hlc_rcv                   : (hlc.physical, hlc.logical + 1)
  | otherwise                             : (hlc_rcv.physical,
                                             hlc_rcv.logical + 1)
```

This guarantees two properties:

1. **Bounded skew.** `hlc.physical ≥ wall_clock_now - ε` for the
   ε-bound the TrueTime oracle reports.
2. **Causal monotonicity.** If event `A` causally precedes event
   `B`, then `hlc(A) < hlc(B)` lexicographically.

HLC is the canonical timestamp throughout rhizome — MVCC keys
carry it, idempotency tokens carry it, raft entries carry it,
gossip carries it. Anything storage-related is timed by HLC.

### 3.2 TrueTime oracle and commit-wait <a name="truetime"></a>

HLC by itself is enough for snapshot isolation, but *not* for
external consistency. The reason is subtle: two transactions on
different nodes can each pick `commit_ts` from their local HLC
clocks in an order that does not match real time.

External consistency requires commit-wait. The recipe (Corbett et
al., 2013, generalised in Kulkarni et al.) is:

1. Pick `commit_ts = hlc.now()` after raft has durably committed
   the prepared transaction.
2. Ask the TrueTime oracle for the current uncertainty interval
   `[earliest, latest]`.
3. Sleep until *real* wall clock exceeds `commit_ts.physical + ε`,
   where `ε` is the oracle's current half-width.
4. Only then acknowledge `ok` to the client.

The wait happens on the coordinator only; raft apply on followers
is not gated by it.

rhizome ships two oracles:

| Implementation | Bound `ε` | When to use |
| :------------- | :-------- | :---------- |
| `NtpTrueTime` (default) | Configurable; ≈ 7 ms with disciplined NTP | Any host with reasonable NTP service. |
| `PtpTrueTime` (Linux) | Sub-millisecond (typically < 1 ms) against a locked PHC | Hosts with `ptp4l` / `phc2sys` against a grand-master clock. |

A third implementation, `MockTrueTime`, is available for tests
(advances an internal counter instead of sleeping). It is shipped
in production builds so integration tests can run deterministically,
but every node logs a `WARN` when it boots with the mock oracle.

The full proof of external consistency under this construction is
in [§10](#correctness).

See [ADR-002](adr/002-hybrid-time-vs-true-time.md) for the choice
of HLC + commit-wait over the alternatives (pure TrueTime, pure
HLC, centralised TSO).

---

## 4. Snapshot Isolation <a name="si"></a>

Under `SNAPSHOT` isolation, every read inside a transaction sees
the database as it was at `start_ts`. The implementation is the
classical multi-version one:

- Every committed write of `vertex_id` lives in `CF_MVCC_VERTICES`
  keyed by `(vertex_id, commit_ts)`.
- A read at `start_ts` does a `seek_for_prev((vertex_id, start_ts))`
  in the column family and returns the version with the largest
  `commit_ts ≤ start_ts`.
- Tombstones are versions with `is_tombstone = true`; a seek that
  lands on a tombstone returns `NotFound`.

Writes are buffered in the `Transaction`'s in-memory write set;
they are not visible to anybody (including the same transaction's
later reads — which are served from the snapshot, not the write
set) until `CommitTx`.

Write-write conflicts are detected at commit time. The Percolator
prewrite (§6) acquires a row-level lock keyed by `(vertex_id,
start_ts)`. A second transaction trying to lock the same row sees
the existing lock and waits (or aborts, per the lock policy).

`SI` does not prevent **write-skew anomalies** — the classical
"two doctors on call" example — which is why `SERIALIZABLE` exists.

---

## 5. Serializable Snapshot Isolation <a name="ssi"></a>

The `SERIALIZABLE` level adds the Cahill–Fekete–Röhm conflict
graph algorithm (SIGMOD 2008) on top of `SNAPSHOT`. The idea:

> Every cycle in a snapshot-isolation execution that violates
> serialisability contains at least one **pivot** — a transaction
> with incoming *and* outgoing `rw`-antidependencies. Aborting any
> pivot is enough to break the cycle.

The implementation:

1. Every transaction has a slot in `transaxxxtion::ssi::ConflictGraph`
   with `start_interval = [start_ts.earliest, start_ts.latest]`,
   `read_set: HashSet<Key>`, and `write_set: HashSet<Key>`.
2. On every read of `k`, the tracker records an `rw`-edge from
   *every* transaction that wrote `k` with `commit_ts >
   self.start_ts` (the reader could not see those writes; they
   antidepend on this read).
3. On every write of `k`, the tracker records an `rw`-edge to
   *every* concurrent transaction that read `k` (any read in
   that transaction's history is anti-dependent on this write).
4. At `CommitTx`, the tracker walks the slot's in-edges and
   out-edges. If both sets are non-empty (the slot is a pivot)
   *and* the slot would commit between the two endpoints in
   real time, the commit is rejected with `SerializableAbort`.

The check is purely local — it operates on the in-memory
`ConflictGraph` of the node hosting the transaction's session.
There is no global conflict-graph reconciliation; the property
that *every* SI cycle contains a pivot makes a local check
sufficient.

### False positives

The Cahill algorithm is sound (every aborted transaction would
have been in a serialisability-violating cycle) but not complete
(some cycles are detected pessimistically, leading to aborts that
were technically safe). In practice the abort rate under contended
workloads sits below 1 % at `SERIALIZABLE`; under `SNAPSHOT` it is
strictly zero (no SSI check is performed).

### Graph-shape conflicts

Because rhizome stores adjacency in two mirrored column families
(`CF_EDGES_OUT` and `CF_EDGES_IN`), a write that creates `u → v`
must record reads against the in-edges of `v` to avoid missing
write-skew that runs through the inverse mirror. The transaction
manager handles this; the application never has to think about it.

---

## 6. Percolator-style two-phase commit <a name="percolator"></a>

Cross-shard writes commit through a Percolator-style 2PC (Peng &
Dabek, OSDI 2010). The variant is *fat-lock*: the primary lock
carries the full transaction descriptor so a recovering coordinator
can roll forward or back without consulting an external store.

### 6.1 Column families

```
CF_LOCKS   key = (shard, vertex_id)
           value = LockRecord {
               start_ts: Hlc,
               primary:  (shard, vertex_id),   // pointer; self iff primary
               ttl:      u64 ms,
               kind:     Put | Delete,
               value:    Bytes,                // serialised payload
           }

CF_WRITE   key = (shard, vertex_id, commit_ts)
           value = WriteRecord {
               start_ts: Hlc,
               kind:     Put | Delete,
           }
```

`CF_LOCKS` holds in-flight reservations; `CF_WRITE` holds commit
pointers that direct a reader to the right MVCC version for a
given `read_ts`.

### 6.2 Prepare (prewrite)

The coordinator picks a **primary key** — by convention, the first
write-set entry sorted by `(shard, vertex_id)` — and prewrites all
participants:

```
for participant in tx.write_set:
    participant.put(CF_LOCKS, key, LockRecord {
        start_ts: tx.start_ts,
        primary:  primary_key,
        ttl:      now() + tx_lock_ttl_ms,
        kind:     write.kind,
        value:    write.value,
    })
```

If any participant's `CF_LOCKS` already contains a lock owned by a
*different* transaction, the prewrite returns `LockConflict`; the
coordinator either waits (if the conflicting tx is younger and the
policy allows) or aborts.

### 6.3 Commit

The coordinator picks `commit_ts = hlc.now()` after every prewrite
returns `ok`. The commit phase:

1. **Primary commit.** Atomically (one raft proposal on the
   primary's shard): delete the primary's `CF_LOCKS` entry, put
   `(primary, commit_ts) → WriteRecord{start_ts, kind}` into
   `CF_WRITE`. After this step the transaction is *committed* —
   any reader at `read_ts ≥ commit_ts` who looks for the primary's
   key will see the new version.
2. **Commit-wait.** Block until `wall_clock_now > commit_ts.physical
   + ε`. The TrueTime oracle reports the current ε.
3. **Secondary commit.** For each secondary participant, perform
   the same `CF_LOCKS` delete + `CF_WRITE` put. Secondaries can be
   committed lazily — a reader who arrives early sees the primary
   already committed and learns the `commit_ts` from `CF_WRITE`.

### 6.4 Abort

Aborting at any point before primary commit deletes every
`CF_LOCKS` entry held by the transaction; the secondaries can be
cleaned up lazily by anyone who encounters them.

### 6.5 Orphan-lock cleanup

If a coordinator dies after step 1 but before step 3, the
transaction is committed but secondaries still hold uncommitted
locks. A reader at any node that encounters such a lock checks the
primary:

- If `CF_WRITE` on the primary's shard contains
  `(primary, _, commit_ts)` with `start_ts == lock.start_ts` → the
  transaction committed; the reader rolls the secondary forward
  (delete `CF_LOCKS`, put `CF_WRITE`).
- If no such record exists *and* the lock's TTL has expired → the
  transaction is presumed aborted; the reader rolls the secondary
  back (delete `CF_LOCKS`).
- If TTL has not expired → the reader waits.

The `spawn_lock_cleanup` loop in `TxManager` proactively scans
`CF_LOCKS` for expired entries and performs the same recovery,
keeping the lock-resolution latency bounded.

---

## 7. Transaction lifecycle <a name="lifecycle"></a>

```
              BeginTx                  Read / Write
        +---------------+    ok        +---------------+
        |               +---------->   |               |
client  |   Active      |              |   Active      |  ...
        |               |  err         |               |
        +---------------+ <----+       +---------------+
              |                |              |
              | CommitTx       | AbortTx      | timeout / deadlock
              v                v              v
        +---------------+   +-------+    +----------+
        |  Prewriting   |   |       |    | Poisoned |
        +-------+-------+   |       |    +----+-----+
                |           | Abort |         |
                v           |       |         |
        +---------------+   |       |         |
        |   Committing  |   |       |         |
        +-------+-------+   |       |         |
                |           |       |         |
                v           v       v         v
        +-------+-------+ +-------+-+--+-+----+--+
        |    Commit     | |  Aborted  | |Aborted |
        |    -wait      | +-----------+ +--------+
        +-------+-------+
                |
                v
        +---------------+
        |   Committed   |
        +---------------+
```

The state machine is enforced by `Transaction::transition_to` —
unauthorised transitions return `IllegalState` errors at the gRPC
boundary rather than corrupting in-memory state.

Each state is also a metric label:

```
rhizome_active_transactions{state="active|prewriting|committing|commit_wait"}
```

so an operator can see at a glance how many transactions are
stuck in each phase.

---

## 8. Distributed deadlock detection <a name="deadlock"></a>

Wait-for cycles across shards are detected by the hybrid
architecture described in [ADR-003](adr/003-hybrid-deadlock-detection.md).
The summary:

- **Layer 0 — `LocalWaitGraph`.** Per-shard adjacency list of
  `waiter → holder` edges. Intra-shard cycles are caught here in
  microseconds.
- **Layer 1 — CMH probes.** When a wait edge crosses shard
  boundaries, a Chandy–Misra–Haas probe is dispatched along the
  chain. The probe carries a per-hop cost vector
  (`TxCostHop { tx_id, op_count, started_ms, shard_id }`) so the
  initiator can run the deterministic
  [`VictimSelector`](adr/004-deterministic-victim-selection.md)
  on the returned path without a second RPC.
- **Layer 2 — Tarjan slow path.** Every node pushes its
  `LocalWaitGraph` snapshot to the metastore every 200 ms; the
  orchestrator on the metastore leader runs Tarjan's SCC algorithm
  on the merged graph. Any cycle the fast path missed is caught
  here within ≈ 1 s.

The two paths converge on the same victim because they share the
same selector formula:

```
score(tx) = op_count(tx) * (now - started_ms(tx))
victim    = argmin{ score(tx) for tx in cycle }
tie-break by tx_id ascending
```

Double-aborts (if both paths fire) are no-ops because `TxManager::poison`
is idempotent.

---

## 9. Failure recovery <a name="failures"></a>

### 9.1 Coordinator fails between prewrite and commit

The transaction is in a half-prepared state — every participant
has a `CF_LOCKS` entry, but no `CF_WRITE` entry exists for the
primary. When a reader (or the coordinator's `spawn_lock_cleanup`
loop) encounters an expired lock, it consults the primary's
`CF_WRITE`; not finding it, the transaction is declared **aborted**
and every lock is deleted. The client sees a `Cancelled` or
`Aborted` error and retries.

### 9.2 Coordinator fails after the primary commit

The primary commit is durable in raft. Every secondary still holds
a lock with `kind = Put | Delete` and `primary = (...)`. A reader
that finds a secondary lock consults the primary's `CF_WRITE` and,
seeing a commit record with matching `start_ts`, rolls the
secondary forward (delete `CF_LOCKS`, write `CF_WRITE`). Eventually
every secondary catches up. The transaction is committed in full
even though the coordinator never sent the secondary commits.

### 9.3 Node restart

`TxManager` starts with an empty `TxRegistry` (active sessions are
forgotten — clients that had open transactions see
`SessionLost` and must retry). Half-prepared transactions on this
node are recovered by the cleanup loop as in §9.1 / §9.2.

### 9.4 Network partition isolating a shard's raft quorum

The minority side stops accepting writes (raft requires a majority
to commit). Pending transactions on the minority side see
`Unavailable` on every operation and either retry once the
partition heals or are aborted client-side.

### 9.5 Metastore quorum loss

The metastore raft group requires ≥ 2 of 3 voters. Loss of two
voters halts metastore writes. The data plane keeps serving reads
from the gateway's cached shard map (bounded staleness, capped by
the cache TTL). The Tarjan slow path stops; the CMH fast path
keeps catching cross-shard cycles. Cross-shard transactions whose
lifecycle requires metastore writes (rare — only schema changes
and orchestrator-triggered migrations) wait until quorum is
restored.

---

## 10. Formal correctness arguments <a name="correctness"></a>

### 10.1 Atomicity

> **Claim.** Every transaction commits in full or rolls back in
> full; no intermediate state is visible to external readers.

*Sketch.* The primary commit is the single point of "now committed".
Before it, no `CF_WRITE` exists for any of the transaction's keys;
readers see only locked rows (which they wait on or roll back).
After it, the primary's `CF_WRITE` is visible, and any reader who
finds a secondary lock walks the `primary` pointer, finds the
commit record, and rolls the secondary forward. Hence at any
instant either *all* of the transaction's writes are visible or
*none* are.

### 10.2 Serialisability

> **Claim.** Under `SERIALIZABLE`, every concurrent history is
> equivalent to some serial history.

*Sketch.* Standard SI executions form a "dependency graph" with
ww, wr, and rw edges. Adya et al. (2000) show that every SI
execution that violates serialisability contains a cycle in this
graph, and Cahill et al. (2008) show that every such cycle
contains a transaction with both an incoming and an outgoing
`rw`-edge (a *pivot*). The SSI tracker maintains exactly these
edges and refuses to commit any transaction that is a pivot in
its current graph. Hence every committed history is acyclic in
the dependency graph, i.e. serialisable.

### 10.3 External consistency

> **Claim.** If `T₁.commit < T₂.start` in real time, then `T₁` is
> serialised before `T₂`.

*Sketch.* `T₁.commit_ts` is picked from `hlc.now()` on the
coordinator at primary commit. The coordinator waits until
`wall_clock_now > T₁.commit_ts.physical + ε` before acknowledging
`ok`. By the TrueTime invariant `|wall_clock - hlc.physical| ≤ ε`,
this implies `wall_clock_now > T₁.commit_ts.physical + ε ≥
T₁.commit_ts.physical + (hlc.physical - wall_clock_now)` — i.e.
*real* time at the moment of `ok` strictly exceeds `T₁.commit_ts`.
Any transaction `T₂` that starts after the client received `ok`
calls `hlc.now()` whose physical component is ≥ wall_clock_now ≥
`T₁.commit_ts.physical + ε`, so `T₂.start_ts > T₁.commit_ts`.
Combined with the serialisability argument, this gives external
consistency.

---

## 11. Worked examples <a name="examples"></a>

### 11.1 Simple commit on one shard

```
client -> gateway   BeginTx { isolation: SERIALIZABLE }
gateway -> node-1   Rhizome.BeginTx
node-1              tx_id=42, start_ts=(1700000123450, 0)
client -> gateway   CreateVertex(tx=42, type="Person", props={...})
gateway -> node-1   Rhizome.CreateVertex (tx=42)
node-1              -> Transaction(42).buffer.append(write)
client -> gateway   CommitTx(tx=42)
gateway -> node-1   Rhizome.CommitTx
node-1              -> TxManager.commit:
                       1. prewrite: CF_LOCKS.put(...)             | raft propose
                       2. pick commit_ts = (1700000123451, 0)
                       3. primary commit: CF_LOCKS.del + CF_WRITE.put | raft propose
                       4. commit-wait until wall > 1700000123451+ε
                       5. return ok
client <- gateway   ok { commitTs: (1700000123451, 0) }
```

Latency on a developer machine under NTP: roughly 12-15 ms p50,
with commit-wait contributing ~7 ms.

### 11.2 Cross-shard transaction with deadlock

```
                     shard A                 shard B
T₁: lock x_A         (held)
T₂: lock x_B                                  (held)
T₁: try lock x_B     -> wait                  (wait for T₂)
T₂: try lock x_A     (wait for T₁)            <- wait

Cycle: T₁ -> T₂ -> T₁

LocalWaitGraph on A logs: T₁ waits for T₂; cross-shard - probe
LocalWaitGraph on B logs: T₂ waits for T₁; cross-shard - probe

Probe path collected at the initiator:
  T₁(op_count=3, age=120ms, shard=A) ->
  T₂(op_count=8, age=90ms,  shard=B) ->
  T₁ (initiator sees its own tx_id - cycle confirmed)

VictimSelector.pick(cycle=[T₁, T₂],
                    costs=[(T₁: 3*120=360), (T₂: 8*90=720)],
                    now_ms=...)
  -> T₁ (smaller score wins)

node-A: TxManager.poison(T₁, DeadlockAbort{cycle: [T₁, T₂]})
client of T₁ sees: VictimOfDeadlock, retries.
T₂ acquires lock x_A and proceeds.
```

Detection latency on a 3-shard cycle, NTP-disciplined cluster:
~5 ms p50 from the moment the cycle closes to the moment T₁ is
poisoned. The Tarjan slow path would catch the same cycle within
≈ 400 ms; the fast path is the common case.

### 11.3 SSI write-skew abort

The classical example: two doctors are on call; the invariant is
"at least one doctor must be on call at all times". Two concurrent
transactions each read the invariant ("two doctors are on call,
so I can go off") and write "I am off-call".

```
start: doctor_A = on_call, doctor_B = on_call

T₁: read doctor_A=on, doctor_B=on  (invariant holds: 2 on call)
T₂: read doctor_A=on, doctor_B=on  (invariant holds: 2 on call)

T₁: write doctor_A=off  (buffered)
T₂: write doctor_B=off  (buffered)

T₁: CommitTx
  - SSI tracker: T₁.write_set = {doctor_A}, T₁.read_set = {doctor_A, doctor_B}
  - Tracker found: T₂ has read doctor_A, will write doctor_B
  - T₂ has rw-edge incoming from T₁ (T₁ writes doctor_A that T₂ read)
  - T₂ has rw-edge outgoing to T₁ (T₂ writes doctor_B that T₁ read)
  - T₂ is a pivot; T₁'s commit would close a serialisability-violating cycle
  - One of T₁/T₂ must abort. The SSI tracker picks the not-yet-committed one (T₂).
T₁: ok, doctor_A = off

T₂: CommitTx
  - returns SerializableAbort
T₂: client retries; on retry sees doctor_A = off, refuses to go off-call
```

Under `SNAPSHOT` both `T₁` and `T₂` would commit and the invariant
would be violated. Under `SERIALIZABLE` the SSI tracker prevents
exactly this anomaly.
