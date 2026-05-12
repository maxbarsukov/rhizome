# ADR-005: A raft group for cluster metadata, co-located inside `rhizome-node`

**Status:** Accepted.

**Date:** 2026-04-05 (foundation release; the metastore raft group is
part of the foundation along with the per-shard raft groups).

## Context

The deadlock detector ([ADR-003](003-hybrid-deadlock-detection.md)),
the schema authority, the orchestrator's autonomic loops, and the
cluster's membership service all need a small, strongly-consistent
key-value store for shared state:

| Key | Type | Owner |
| :-- | :--- | :--- |
| `/control/leader` | `LeaderLease { holder_id, expire_ms }` | All orchestrator replicas (CAS on renewal) |
| `/control/deadlock/wait/{shard_id}` | `WaitSnapshot { edges[], costs[] }` | Each data node (writes its own shard's snapshot) |
| `/control/deadlock/aborts/{tx_id}` | `RecentAbort { cycle[], chosen_at_ms }` | Orchestrator leader (after fan-out) |
| `/control/schema/{version}` | `SchemaDocument` (full bytes) | Orchestrator leader (after `PublishSchema`) |
| `/control/nodes/{node_id}` | `NodeEntry { client_addr, peer_addr }` | Each data node (writes its own) |
| `/control/shards/{shard_id}` | `ShardEntry { replicas, leader, range }` | Orchestrator leader |

The data is small (every value is well under 1 KiB), short-lived
(most entries are TTL-bounded), and read more often than written.
Throughput is workload-driven; on a 20-shard cluster the metastore
sees ≈ 100 proposals per second.

The replication semantics required are:

1. **Linearizable writes** — leader-lease renewals must serialise; a
   `WaitSnapshot` published at `t` must be visible to every
   reader at `t + ε`.
2. **Watch streams** — orchestrator followers need to mirror the
   wait-graph and recent-aborts state, so failover finds the
   replacement leader with a warm view.
3. **TTLs** — leases, wait snapshots, and recent-abort entries
   self-clean.
4. **No SPOF** — a single process going down must not lose any of
   the data.

A second consensus implementation specifically for this state
(etcd, a JVM raft library) would duplicate operational and
maintenance burden — and the data plane already has a battle-tested
raft implementation in `clockwork-ferryman`.

## Decision

Use a **separate raft group** running on top of the **same**
`clockwork-ferryman` engine the data plane uses, **co-located** in
the `rhizome-node` binary. The 3 voters are scheduled by a shared
`MultiRaftManager` alongside the shard raft groups.

```
+--- rhizome-node process (Rust) ---------------------------------+
|                                                                  |
|  clockwork-ferryman::MultiRaftManager                            |
|    +- raft group 0..k  (shards on this node)                     |
|    |    state machine: BedrockStateMachine (CF_VERTICES, ...)    |
|    +- raft group METASTORE_GROUP_ID = 0xFFFF_FFFF (3 voters)     |
|         state machine: MetastoreStateMachine (CF_METASTORE)      |
|         only instantiated when this node is a metastore member   |
|                                                                  |
|  Public gRPC:                                                    |
|    - ShardService / TxService (data plane)                       |
|    - MetastoreService          (only on metastore-member nodes)  |
+------------------------------------------------------------------+
```

### Topology

- Default: **3 metastore voters** placed on the three lowest-numbered
  `rhizome-node` instances. Larger clusters can promote a fourth or
  fifth voter for regional coverage.
- Non-voter nodes do not instantiate `MetastoreStateMachine` and do
  not expose `MetastoreService`. They reach the metastore through
  any voter's gRPC endpoint; the client honours a `leader-hint`
  trailer and rotates to the leader.
- The metastore raft transport shares the same TCP port as the
  shard raft transport, demultiplexed by `MultiRaftManager`'s
  `GroupRouter`.

### State machine

`MetastoreStateMachine` is a prefix-scan KV over a dedicated
RocksDB column family (`CF_METASTORE`) in the same `bedrock` engine
the node already uses for shard data. Strictly isolated from shard
keys by prefix; the storage path never crosses the boundary.

Commands (proposed through `MetastoreService.Propose`):

```protobuf
message Command {
  oneof kind {
    PutWait        put_wait        = 1;
    DeleteWait     delete_wait     = 2;
    AcquireLeader  acquire_leader  = 3;
    RenewLeader    renew_leader    = 4;
    ReleaseLeader  release_leader  = 5;
    RecordAbort    record_abort    = 6;
    PutSchema      put_schema      = 7;
    PutNode        put_node        = 8;
    DeleteNode     delete_node     = 9;
    PutShard       put_shard       = 10;
    DeleteShard    delete_shard    = 11;
  }
}
```

Each command carries its own pre-condition (for example,
`RenewLeader` requires `holder_id == current_holder &&
now < current_expire + grace`). The state machine rejects the
proposal at apply time if the pre-condition fails; the caller sees
a typed error and decides whether to retry.

### Gateway / orchestrator client

The Kotlin `MetastoreClient` connects to any metastore-member
node:

```kotlin
interface MetastoreClient : AutoCloseable {
    suspend fun propose(cmd: Command): ProposeResponse
    suspend fun read(key: String, linearizable: Boolean = true): ByteString?
    suspend fun readPrefix(prefix: String, linearizable: Boolean = true): List<KvEntry>
    fun watch(prefix: String, sinceIndex: Long = 0L): Flow<WatchEvent>
}
```

The client retries on `UNAVAILABLE` and `FAILED_PRECONDITION` and
rotates to the leader on the next attempt. Watch streams resume on
`last_mod_index + 1` across reconnects, so an orchestrator that
just took over leadership starts with a warm wait-graph mirror.

### Bootstrap

The 3 metastore voters discover each other through a static peer
list (`metastore.peers = "1@node1:7791,2@node2:7791,3@node3:7791"`)
read from configuration. On first boot, they form the initial group
via joint consensus; subsequent voter changes go through
`AddVoter` / `RemoveVoter` proposals (see
[ADR-008](008-metastore-bootstrap.md) for the full bootstrap and
membership-evolution rules).

This avoids a circular dependency: the orchestrator reads `/control/*`
from the metastore, the metastore needs no orchestrator to bootstrap
— the peer list is static at the binary's startup.

## Consequences

**Positive.**

- **One consensus implementation** in the whole stack. Snapshot
  compaction, log rotation, membership change, lease handling —
  all use the same `clockwork-ferryman` code path on both the data
  plane and the metastore.
- **One binary, one image, one lifecycle.** Operators manage
  `rhizome-node` containers; the metastore lives inside them.
- **Local fast reads.** When an orchestrator is co-located with a
  metastore voter, leader-lease lookups are a memory hit, not a
  network round-trip.
- **The control plane becomes stateless.** Every Kotlin orchestrator
  replica reads its state from the metastore at startup; failover
  is a leader-lease takeover, not a cold start.
- **No external etcd.** The cluster ships with one consensus
  primitive and zero external co-ordinators.

**Negative.**

- **Co-located failure domain.** Crashing the `rhizome-node` process
  on a metastore voter takes down both the local shard replicas and
  the local metastore replica simultaneously. Raft quorum (the
  other two voters) is unaffected — but a node loss is doubly
  expensive in terms of recovery work.
- **Bootstrap requires a static peer list** in configuration. This
  is documented in [`docs/deployment.md`](../deployment.md); an
  operator who mistypes the list will see a clear startup error
  rather than silent split-brain (the joint-consensus protocol
  refuses to form a group from disagreeing peer lists).
- **`MultiRaftManager` complexity.** Scheduling multiple raft groups
  on one tokio runtime with one shared transport requires the
  manager to multiplex ticks and demultiplex incoming messages by
  group id. The complexity is hidden inside `clockwork-ferryman`;
  the failure modes show up in
  `rhizome_multi_raft_tick_lag_seconds`.

**Neutral.**

- The dev / CI tooling can also run the metastore as a standalone
  binary (`rhizome-metastore`) — the same library crate, just
  without the shard raft groups co-located. This is useful when
  iterating on metastore-only changes without spinning up the rest
  of `rhizome-node`.

## Alternatives considered

| Alternative | Why not chosen |
| :---------- | :------------- |
| **External etcd for leader lease and replicated wait graph.** | Adds a second consensus primitive to the stack. Etcd outage stops cross-shard deadlock detection. The replicated wait-graph would need a separate "shadow" channel because etcd's value-size and write-rate limits are unfriendly to short-TTL keys at this rate. |
| **Apache Ratis / Atomix (JVM-native raft).** | Adds a *second* full raft implementation to maintain, in a different language. Two snapshot formats, two log formats, two debugging stories. The benefit (no FFI) does not compensate. |
| **Standalone `rhizome-metastore` binary in production.** | Doubles the deployable surface (separate process, separate image, separate lifecycle) without any availability benefit — the same number of physical nodes, the same number of failure domains, just more containers. The standalone path is kept for dev/CI but is not the production target. |
| **Single Kotlin process holding state in-memory + JVM raft.** | Single point of failure (no replication). Fails the "no SPOF" requirement immediately. |

## References

- [ADR-001: Tech decisions](001-tech-decisions.md) — the Rust /
  Kotlin split this layering is consistent with.
- [ADR-003: Hybrid deadlock detection](003-hybrid-deadlock-detection.md)
  — the metastore replicates the wait-graph snapshots that the
  Tarjan slow path consumes.
- [ADR-004: Deterministic victim selection](004-deterministic-victim-selection.md)
  — the deadlock-resolution path explicitly does *not* depend on
  the metastore; the fast path stays peer-to-peer.
- [ADR-007: Plane layering](007-plane-layering.md) — the metastore
  is L2 (replicated KV substrate); the Kotlin orchestrator at L3 is
  a stateless client.
- [ADR-008: Metastore bootstrap and membership](008-metastore-bootstrap.md)
  — the full bootstrap and joint-consensus rules referenced above.
- `clockwork-ferryman::MultiRaftManager` — the scheduler that
  co-locates shard groups and the metastore group.
- `bedrock::cf::CF_METASTORE` — the column-family layout.
