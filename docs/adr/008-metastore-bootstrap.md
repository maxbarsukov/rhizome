# ADR-008: Metastore bootstrap and membership evolution

**Status:** Accepted.

**Date:** 2026-05-07.

## Context

The metastore is a 3-voter raft group co-located inside `rhizome-node`
([ADR-005](005-raft-metastore-group.md)). Two membership questions
need clear answers:

1. **How does the metastore group bootstrap on first boot?** No
   metastore exists yet; nodes cannot read their peer list from a
   metastore they have not formed.
2. **How does the membership evolve later?** Operators replace
   crashed voters, expand the quorum from 3 to 5 for regional
   coverage, or retire old hardware. The membership must change
   without invalidating clients that learned an outdated peer list.

There are also two *kinds* of membership in this system, and they
must not be confused:

| | **Metastore membership** (quorum) | **Data-plane membership** (registry) |
| :--- | :----------------------------------- | :------------------------------------- |
| Cardinality | 3-5 nodes | tens to hundreds of `rhizome-node` instances |
| Change rate | Rare, admin-driven (resize, replace) | Frequent, automatic (autoscale, replace-on-failure) |
| Authoritative source | The raft group's own state (`raft::ConfChange`) | KV records *inside* the metastore (`/control/nodes/*`, `/control/shards/*`) |
| Who changes it | Explicit admin operation (`AddMember`/`RemoveMember` proposal) | Orchestrator autonomy + admin API |
| Read by clients | Bootstrap **seed** + self-discovery | Linearizable read from the metastore |
| Failure mode | Loss of `> ⌊(N-1)/2⌋` voters halts the metastore | Loss of a node triggers shard re-replication via the orchestrator |

Mixing these two membership concepts in code or in operator-facing
flags leads to fragility: if `--metastore-peers` is treated as the
authoritative member list, then changing the metastore quorum
requires restarting every client; conversely, if the data-plane
registry tries to bootstrap from a metastore whose peers are unknown,
there is a chicken-and-egg problem.

The reference architecture for this separation is `etcd` in
Kubernetes: 3-5 etcd voters are bootstrapped from a static seed list
in their startup configuration; the rest of the cluster discovers
their actual current endpoints through etcd itself once it is up.

## Decision

Use **static seeds for bootstrap, self-discovery through the
metastore for runtime**, and keep the two membership concepts
strictly separate.

### Bootstrap

On first boot, every node that is supposed to be a metastore voter
reads `metastore.peers` from configuration:

```toml
metastore.member = true
metastore.peers = "1@node1:7791,2@node2:7791,3@node3:7791"
metastore.raft_addr = "0.0.0.0:7791"
metastore.grpc_addr = "0.0.0.0:7780"
```

The three voters reach each other through the listed addresses, run
joint consensus, and form the initial group. Non-voter nodes never
read `metastore.peers` — they connect through any voter's gRPC
endpoint listed in `metastore.seeds` (see below).

### Client connection (seeds + self-discovery)

Every component that consumes the metastore — the Kotlin gateway,
the Kotlin orchestrator, non-voter `rhizome-node` instances — uses
**seeds**, not authoritative peers:

```yaml
metastore:
  seeds:
    - node1:7780
    - node2:7780
    - node3:7780
```

A seed is enough to find one reachable metastore endpoint. After
the first successful connection, the client:

1. Reads `/meta/members` from the metastore (linearizable). This
   returns the authoritative list of current voters with their
   current endpoints.
2. Subscribes to `Watch("/meta/members")` to receive updates when
   the membership changes.
3. Keeps both a **static seed list** (fallback for cold starts)
   and a **dynamic member list** (refreshed from the watch).

A seed can be a single entry — one reachable endpoint is enough to
bootstrap. In practice, deployments list all current voters as
seeds, so a single voter being unreachable does not block startup.

### Embedding does not imply universal membership

`rhizome-node` runs with an explicit `metastore.member = true|false`
flag. Only nodes with `member = true` instantiate
`MetastoreStateMachine` inside `MultiRaftManager`; the rest are
**clients** of the metastore through the same `GrpcMetastoreClient`,
even when a voter happens to be co-located on the same host.

This keeps the metastore group size small (3 by default) regardless
of how large the data-plane tier grows.

### Membership evolution

Changing the metastore quorum (adding a voter, removing a failed
voter, resizing 3 → 5) is done through dedicated raft commands:

```protobuf
message AddMember    { uint64 node_id = 1; string raft_addr = 2; string grpc_addr = 3; }
message RemoveMember { uint64 node_id = 1; }
```

The flow:

1. An admin issues `rhizome-ctl metastore add-member <node-id>
   <raft-addr> <grpc-addr>`.
2. The CLI submits `AddMember` as a metastore proposal.
3. The state machine validates it (the new node is reachable, the
   resulting quorum is odd-sized) and updates `/meta/members`.
4. Behind the scenes, the raft layer goes through a joint-consensus
   transition `C_old → C_old,new → C_new`. No requests are lost; the
   joint state requires majority of both `old` and `new` to commit.
5. Every metastore client receives the `/meta/members` watch event
   and rotates its connection pool to include the new endpoint.

The same flow in reverse handles `RemoveMember`.

Crashed voters that need to be replaced are handled as
`RemoveMember(crashed) → AddMember(replacement)`. The metastore
remains available throughout if the remaining quorum is healthy.

### Invariants

1. **Two membership sets, two lifecycles.** The metastore quorum
   (3-5 voters) changes rarely via explicit admin ops. The
   data-plane registry (`/control/nodes/*`, `/control/shards/*`)
   changes often via orchestrator autonomy. Code, logs, and
   metrics never conflate the two.
2. **`metastore.seeds`, not `metastore.peers`.** The client-side
   configuration key is `seeds`. Only the voter-side bootstrap
   configuration uses `peers`, and it is meaningful only at first
   boot — after that, the raft group's own persistent state is
   authoritative.
3. **`metastore.member` is explicit per node.** A node opts in to
   being a metastore voter. There is no implicit "first three
   nodes are voters" rule; the operator picks deliberately.
4. **`AddMember` / `RemoveMember` are separate from data-plane
   commands.** The state machine rejects any attempt to change
   quorum membership through, e.g., a `PutNode` proposal.
5. **Cold-start fallback to seeds.** If `/meta/members` is empty
   (the very first cluster boot) or unreachable, the client uses
   its seeds as the authoritative list. Once any metastore read
   succeeds, the dynamic view takes over.

## Consequences

**Positive.**

- **One source of truth for membership** (the raft group's own
  persistent state). Clients consume it through the same metastore
  API they use for everything else.
- **Operationally familiar.** This is the same pattern etcd,
  CockroachDB, and Consul use; operators who know any of those
  recognise it immediately.
- **Quorum resize without client restart.** Going from 3 to 5
  voters is two `AddMember` proposals; every metastore client
  picks up the change through its watch.
- **No external discovery service.** Seeds are static config,
  not DNS SRV records or a separate service-discovery mesh.

**Negative.**

- **Seed staleness is possible.** If every seed becomes unreachable
  *and* the dynamic-view cache has expired, a cold-starting client
  cannot find the metastore. Mitigated by listing all current
  voters as seeds in the deployment manifest; in practice this
  list rotates only when the cluster is reconfigured, which is
  rare.
- **Joint consensus has its own subtleties.** Pre-vote, lease
  expiry, and the joint phase's quorum requirement (majority of
  both `old` and `new`) all matter during a membership change.
  These are properties of `clockwork-ferryman`'s raft
  implementation, not of this ADR, but operators benefit from
  doing membership changes one at a time during low-traffic
  windows.

**Neutral.**

- A future optional path is DNS-based seed resolution (e.g.
  `metastore.seeds = ["_metastore._tcp.rhizome.local"]`) for
  environments that already operate a service-discovery DNS.
  This is purely additive on top of the seed mechanism.

## Alternatives considered

| Alternative | Why not chosen |
| :---------- | :------------- |
| **Authoritative `--metastore-peers` flag, no dynamic discovery.** | Every metastore membership change requires restarting every client with a new flag value. Does not scale beyond hand-managed clusters. |
| **Gossip / SWIM membership protocol** layered on top of raft. | Adds a second source of truth for the same data. Two membership protocols can disagree; the raft group already knows its membership. |
| **DNS SRV records as the sole discovery mechanism.** | Requires a DNS infrastructure that updates synchronously with raft membership changes. Adds an external dependency that defeats the "one consensus primitive, no external coordinator" property. Considered as an *optional* layer on top of seeds for future operator convenience, but not as the primary mechanism. |
| **Discover metastore endpoints through the data-plane registry.** | Chicken-and-egg: the data-plane registry lives *inside* the metastore. |

## References

- [ADR-005: Raft metastore group](005-raft-metastore-group.md) —
  defines the group whose membership this ADR governs.
- [ADR-007: Plane layering](007-plane-layering.md) — places the
  metastore at L2 and the registry consumers at L3; this ADR
  reinforces that boundary.
- Ongaro & Ousterhout, *In Search of an Understandable Consensus
  Algorithm*, USENIX ATC, 2014 — the joint-consensus algorithm.
- *etcd documentation: Bootstrapping*, etcd.io — the canonical
  prior art for the seed pattern.
- `clockwork-ferryman::raft::ConfChange` — the raft API that
  `AddMember` / `RemoveMember` proposals invoke.
- `rhizome-metastore::commands::{AddMember, RemoveMember}` — the
  metastore command implementations.
