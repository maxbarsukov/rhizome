# API reference

rhizome exposes three concentric API surfaces:

1. **GraphQL** at `https://<gateway>:8081/graphql`. The recommended
   surface for applications. Covers every CRUD, traversal,
   aggregation, KNN, and transaction operation.
2. **gRPC** on every `rhizome-node` at `:7001`. Lower overhead,
   strongly typed, suitable for performance-sensitive clients and
   language bindings that prefer protobuf to GraphQL.
3. **Admin gRPC** on every `rhizome-node` at `:7002`. Operational
   surface used by the orchestrator and the `rhizome-ctl` CLI:
   shard management, replica moves, snapshot triggers,
   cluster-status reads.

This document is the full reference. For the conceptual model
behind the operations see [`architecture.md`](architecture.md); for
the transaction semantics see [`transactions.md`](transactions.md).

## Table of contents

1. [GraphQL surface](#graphql)
   1. [Scalar and enum types](#graphql-types)
   2. [Object types](#graphql-objects)
   3. [Input types](#graphql-inputs)
   4. [Queries](#graphql-queries)
   5. [Mutations](#graphql-mutations)
   6. [Errors](#graphql-errors)
2. [gRPC services](#grpc)
   1. [Rhizome — data plane](#grpc-rhizome)
   2. [MetastoreService — cluster metadata](#grpc-metastore)
   3. [ControlService — node administration](#grpc-control)
3. [Internal services](#internal-services)
4. [Error codes](#errors)
5. [Pagination](#pagination)
6. [Examples](#examples)

---

## 1. GraphQL surface <a name="graphql"></a>

The schema lives in `gateway/src/main/resources/schema.graphqls`
and is wired by `SchemaBuilder.kt`. Below is a summary; for an
exhaustive list use GraphQL introspection or the playground at
`/graphql/playground`.

### 1.1 Scalar and enum types <a name="graphql-types"></a>

```graphql
scalar Long          # signed 64-bit integer
scalar UnsignedLong  # unsigned 64-bit integer, presented as a string
scalar JSON          # arbitrary JSON value (for property bags)

enum IsolationLevel {
  UNSPECIFIED         # falls back to SERIALIZABLE
  READ_COMMITTED
  SNAPSHOT
  SERIALIZABLE        # default
}

enum SortDirection { ASC, DESC }
```

### 1.2 Object types <a name="graphql-objects"></a>

```graphql
type Vertex {
  id:          Long!
  type:        String!
  properties:  [Property!]!
  embedding:   [Float!]
  updatedAt:   Hlc
}

type Edge {
  from:        Long!
  to:          Long!
  edgeType:    String!
  weight:      Float!
  properties:  [Property!]!
  updatedAt:   Hlc
}

type Property {
  key:   String!
  value: JSON!
}

type Hlc {
  physical: Long!
  logical:  Int!
}

type TxHandle {
  txId:    Long!
  startTs: Hlc!
  nodeId:  Long!     # sticky-router pin; subsequent calls must reach this node
}

type CommitResult {
  ok:       Boolean!
  commitTs: Hlc
}

type AggregateResult {
  groups: [AggregateGroup!]!
}

type AggregateGroup {
  key:    [Property!]!
  values: [Property!]!     # count, sum, avg, min, max as JSON
}

type TraversePage {
  vertices: [Vertex!]!
  cursor:   String         # opaque; pass to next call to continue
  pageMeta: PageMeta!
}

type PageMeta {
  pageSize:      Int!
  page:          Int!
  hasMore:       Boolean!
  totalVisited:  Long
}
```

### 1.3 Input types <a name="graphql-inputs"></a>

```graphql
input TxHandleInput {
  txId:             Long!
  startTsPhysical:  Long!
  startTsLogical:   Int!
}

input PropertyInput {
  key:   String!
  value: JSON!
}

input CreateVertexInput {
  type:        String!
  properties:  [PropertyInput!]
  embedding:   [Float!]
}

input CreateEdgeInput {
  from:        Long!
  to:          Long!
  edgeType:    String!
  weight:      Float
  properties:  [PropertyInput!]
}

input TraverseFilter {
  edgeTypes:        [String!]
  predicate:        JSON           # property-predicate, e.g. { country: "UK" }
  hopLimit:         Int            # default 5
}

input AggregatePipeline {
  match:    JSON
  groupBy:  [String!]
  measure:  [AggregateMeasure!]!
}

input AggregateMeasure {
  field: String
  op:    AggregateOp!
  alias: String
}

enum AggregateOp { COUNT, SUM, AVG, MIN, MAX }
```

### 1.4 Queries <a name="graphql-queries"></a>

```graphql
type Query {
  # Single-vertex read; respects optional tx snapshot or time-travel.
  vertex(
    id:    Long!
    tx:    TxHandleInput          # optional - default snapshot
    at:    Hlc                    # optional - time-travel read
  ): Vertex

  # BFS traversal (server-streamed in gRPC; flat array in GraphQL).
  traverse(
    from:        Long!
    depth:       Int! = 2
    edgeTypes:   [String!]
    tx:          TxHandleInput
  ): [Vertex!]!

  # Cursor-paginated traversal. Returns one page at a time; pass
  # `cursor` to fetch the next page consistently against the same
  # snapshot.
  traversePaginated(
    from:        Long!
    depth:       Int! = 2
    filter:      TraverseFilter
    pageSize:    Int! = 50
    cursor:      String           # opaque; obtained from the previous page
    tx:          TxHandleInput
  ): TraversePage!

  # K-nearest-neighbours over the HNSW vector index. Optional
  # metadata filter narrows the candidate set.
  knn(
    embedding:   [Float!]!
    k:           Int! = 10
    filter:      TraverseFilter
    tx:          TxHandleInput
  ): [Vertex!]!

  # Aggregation pipeline; modelled on MongoDB/PostgreSQL aggregate.
  aggregate(
    pipeline:    AggregatePipeline!
    tx:          TxHandleInput
  ): AggregateResult!
}
```

### 1.5 Mutations <a name="graphql-mutations"></a>

```graphql
type Mutation {
  # Transaction lifecycle.
  beginTransaction(
    isolation: IsolationLevel = SERIALIZABLE
    timeoutMs: Int             = 5000
  ): TxHandle!

  commitTransaction(tx: TxHandleInput!): CommitResult!
  abortTransaction(tx: TxHandleInput!): Boolean!

  # CRUD - every mutation accepts an optional tx; without it,
  # the gateway opens a single-statement implicit transaction.
  createVertex(input: CreateVertexInput!, tx: TxHandleInput): Vertex!
  deleteVertex(id:    Long!,              tx: TxHandleInput): Boolean!
  restoreVertex(id:   Long!,              tx: TxHandleInput): Vertex!

  createEdge(input:   CreateEdgeInput!, tx: TxHandleInput): Edge!
  deleteEdge(from: Long!, to: Long!, edgeType: String!, tx: TxHandleInput): Boolean!
  restoreEdge(from: Long!, to: Long!, edgeType: String!, tx: TxHandleInput): Edge!
}
```

### 1.6 Errors <a name="graphql-errors"></a>

GraphQL errors carry a structured `extensions` object alongside
the standard `message`:

```graphql
{
  "errors": [{
    "message": "transaction was aborted by deadlock detector",
    "extensions": {
      "code": "VICTIM_OF_DEADLOCK",
      "txId": "42",
      "cycle": [42, 99, 7]
    }
  }],
  "data": null
}
```

The full `extensions.code` catalogue is in [§4](#errors).

---

## 2. gRPC services <a name="grpc"></a>

All proto files live in `proto/rhizome/v1/`. Below are the
public-facing services; the internal services (raft transport,
shard storage, deadlock probes, percolator participant) are
summarised in [§3](#internal-services).

### 2.1 `Rhizome` — data plane <a name="grpc-rhizome"></a>

The user-facing data-plane service. Exposed on every node at the
public gRPC port; routed by the gateway in production deployments.

```protobuf
service Rhizome {
  // Vertex CRUD
  rpc CreateVertex (CreateVertexRequest)  returns (VertexResponse);
  rpc GetVertex    (GetVertexRequest)     returns (VertexResponse);
  rpc DeleteVertex (DeleteVertexRequest)  returns (DeleteVertexResponse);
  rpc RestoreVertex(RestoreVertexRequest) returns (RestoreVertexResponse);

  // Edge CRUD
  rpc CreateEdge   (CreateEdgeRequest)    returns (EdgeResponse);
  rpc DeleteEdge   (DeleteEdgeRequest)    returns (DeleteEdgeResponse);
  rpc RestoreEdge  (RestoreEdgeRequest)   returns (RestoreEdgeResponse);

  // Read-path
  rpc Traverse            (TraverseRequest)          returns (stream Vertex);
  rpc TraversePaginated   (TraversePaginatedRequest) returns (TraversePaginatedResponse);
  rpc VectorSearch        (VectorSearchRequest)      returns (VectorSearchResponse);
  rpc KnnPaginated        (KnnPaginatedRequest)      returns (KnnPaginatedResponse);
  rpc Aggregate           (AggregateRequest)         returns (AggregateResponse);
  rpc BatchQuery          (BatchQueryRequest)        returns (BatchQueryResponse);

  // Transaction lifecycle
  rpc BeginTx  (BeginTxRequest)  returns (BeginTxResponse);
  rpc CommitTx (CommitTxRequest) returns (CommitTxResponse);
  rpc AbortTx  (AbortTxRequest)  returns (AbortTxResponse);
}
```

Every request that touches data accepts an optional
`TxHandle tx = …` field; without it, the server opens a
single-statement implicit transaction at the configured default
isolation level.

Streaming notes:

- `Traverse` is server-streamed; messages flow as each frontier
  hop completes. The stream terminates with `OK` on natural end
  or `Cancelled` on client-side cancellation.
- Other reads (`TraversePaginated`, `KnnPaginated`) are unary —
  they return one page per call with an opaque `cursor` for
  continuation.

### 2.2 `MetastoreService` — cluster metadata <a name="grpc-metastore"></a>

Replicated KV substrate. Exposed only on nodes that carry the
metastore raft replica (three nodes by default, see
[ADR-005](adr/005-raft-metastore-group.md)). Non-voter nodes
respond with `Unimplemented`; clients honour a `leader-hint`
trailer and rotate to the metastore leader.

```protobuf
service MetastoreService {
  rpc Propose    (ProposeRequest)    returns (ProposeResponse);
  rpc Read       (MetaReadRequest)   returns (MetaReadResponse);
  rpc ReadPrefix (ReadPrefixRequest) returns (ReadPrefixResponse);
  rpc ReadIndex  (ReadIndexRequest)  returns (ReadIndexResponse);
  rpc Watch      (WatchRequest)      returns (stream WatchEvent);
}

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
    AddMember      add_member      = 12;
    RemoveMember   remove_member   = 13;
  }
}
```

`Read` and `ReadPrefix` take a `linearizable: bool` flag; when
true, the call goes through `ReadIndex` and observes every commit
up to a quorum-acknowledged read index. When false, the leader
serves from its local applied state under the read lease.

`Watch` is server-streamed; resumes on `since_index + 1` across
reconnects. Watchers see `WatchEvent { key, value, mod_index,
kind: Upsert|Delete|Expire, published_at_ms }`.

The full key namespace and pre-conditions are documented in
[ADR-005](adr/005-raft-metastore-group.md) and
[ADR-008](adr/008-metastore-bootstrap.md).

### 2.3 `ControlService` — node administration <a name="grpc-control"></a>

Operational surface used by the orchestrator and `rhizome-ctl`.
Not on the request path; called only by trusted control-plane
components. mTLS is mandatory.

```protobuf
service ControlService {
  rpc AddReplica    (AddReplicaRequest)    returns (ControlAck);
  rpc RemoveReplica (RemoveReplicaRequest) returns (ControlAck);
  rpc TransferLeader(TransferLeaderRequest) returns (ControlAck);
  rpc CreateShard   (CreateShardRequest)   returns (ControlAck);
  rpc TakeSnapshot  (TakeSnapshotRequest)  returns (ControlAck);
  rpc GetNodeStatus (GetNodeStatusRequest) returns (NodeStatus);
}

message NodeStatus {
  uint64 node_id            = 1;
  string version            = 2;
  repeated ShardStatus shards = 3;
  bool   metastore_member   = 4;
  uint64 uptime_seconds     = 5;
}

message ShardStatus {
  uint64 shard_id      = 1;
  string role          = 2;   // "leader" | "follower" | "learner" | "witness"
  uint64 last_applied  = 3;
  uint64 leader_id     = 4;
}
```

The operations are idempotent — `AddReplica` for an already-present
replica returns `ok` rather than failing. This matches the
operator workflow of "ensure the desired state" rather than "issue
exactly-once commands".

---

## 3. Internal services <a name="internal-services"></a>

These services exist on every node but are not exposed externally.
They speak only between rhizome processes, always over mTLS.

| Service | Methods | Used by |
| :------ | :------ | :------ |
| `RaftTransport` | `Step(stream RaftEnvelope) returns (stream RaftAck)`, `InstallSnapshot(stream SnapshotChunk) returns (InstallSnapshotResponse)` | Peer-to-peer raft replication between shard members. |
| `ShardService` | `Read`, `Write`, `Scan(stream)` | Direct storage access during snapshot install and bulk recovery. Never on the request path. |
| `TxService` | `Prepare`, `Commit`, `Abort`, `Classify` | Cross-shard Percolator 2PC participant API. The coordinator on one shard calls these on every participant shard. |
| `DeadlockService` | `ReportWaits`, `Abort`, `Probe` | Cross-shard deadlock detection: shards push wait-graph snapshots to the orchestrator (`ReportWaits`), peer-to-peer CMH probes flow over `Probe`, victim aborts arrive as `Abort`. |

The exact message shapes are in `proto/rhizome/v1/{raft,internal}.proto`;
applications never construct these directly.

---

## 4. Error codes <a name="errors"></a>

All errors are returned as gRPC `Status` with the canonical code
plus an extended `code` string in trailer metadata. GraphQL maps
the same set into `errors[*].extensions.code`.

| gRPC `Status` | `code` extension | Meaning | Retry-safe? |
| :------------ | :--------------- | :------ | :---------- |
| `INVALID_ARGUMENT` | `VALIDATION_ERROR` | Request fails schema or type validation. | No — fix the request. |
| `INVALID_ARGUMENT` | `SCHEMA_MISMATCH` | Property type or required-field constraint violated. | No. |
| `NOT_FOUND` | `VERTEX_NOT_FOUND` / `EDGE_NOT_FOUND` | The referenced vertex / edge does not exist at the read timestamp. | No. |
| `FAILED_PRECONDITION` | `OUT_OF_RETENTION` | `at:` timestamp is older than the MVCC retention window. | No — read at a more recent timestamp. |
| `FAILED_PRECONDITION` | `IDEMPOTENT_REPLAY` | The request id has already been observed and committed; the cached result is returned. | n/a — already succeeded. |
| `FAILED_PRECONDITION` | `WRONG_NODE` | Sticky transaction routed to the wrong node. | Yes — gateway will rotate. |
| `RESOURCE_EXHAUSTED` | `RATE_LIMIT` | Per-tenant rate limit exceeded. | Yes after `Retry-After`. |
| `RESOURCE_EXHAUSTED` | `QUOTA_EXHAUSTED` | Storage / vertex-count / QPS quota for the tenant. | No — operator action. |
| `ABORTED` | `SERIALIZABLE_ABORT` | SSI conflict-graph pivot abort. | Yes — restart the transaction. |
| `ABORTED` | `VICTIM_OF_DEADLOCK` | Picked as the deadlock victim. | Yes — restart with backoff. |
| `ABORTED` | `WRITE_CONFLICT` | Optimistic write-write conflict at commit. | Yes — restart. |
| `UNAVAILABLE` | `SHARD_LEADER_UNREACHABLE` | The shard's raft leader is unreachable; election may be in progress. | Yes — gateway will retry on the new leader. |
| `UNAVAILABLE` | `METASTORE_UNAVAILABLE` | Metastore quorum loss; admin operations paused. | Yes — wait for quorum. |
| `UNAVAILABLE` | `DRAINING` | Node is in graceful shutdown; new sessions rejected. | Yes — gateway will rotate to another node. |
| `UNAUTHENTICATED` | `MISSING_TOKEN` / `INVALID_TOKEN` | JWT missing or invalid on the gateway. | No — refresh credentials. |
| `PERMISSION_DENIED` | `ABAC_DENY` | Attribute-based access check denied the operation. | No — check policy. |
| `CANCELLED` | `CLIENT_CANCELLED` | The client closed the stream / dropped the call. | Yes if intentional. |
| `DEADLINE_EXCEEDED` | `TX_TIMEOUT` | Transaction exceeded its `timeoutMs` lifetime. | Yes after a fresh begin. |
| `INTERNAL` | `INVARIANT_VIOLATION` | A server-side invariant failed. Logged with a request id. | Probably no — file a bug with the request id. |

`extensions.txId` is included whenever the error arose inside a
transaction. `extensions.cycle: [tx_id, …]` is included for
deadlock victims so postmortem tooling can correlate.

---

## 5. Pagination <a name="pagination"></a>

Every read that can produce more than `page_size` results uses
**cursor pagination**. The cursor is an opaque base64-encoded
blob; clients must not parse or modify it.

```graphql
query firstPage {
  traversePaginated(
    from: 42, depth: 3, pageSize: 50
  ) {
    vertices { id, type }
    cursor
    pageMeta { hasMore, page, totalVisited }
  }
}

# Pass the returned cursor verbatim to fetch the next page:
query nextPage($cursor: String!) {
  traversePaginated(
    from: 42, depth: 3, pageSize: 50, cursor: $cursor
  ) {
    vertices { id, type }
    cursor
    pageMeta { hasMore }
  }
}
```

The cursor encodes:

- The original query parameters (so the server can reject calls
  whose parameters changed between pages).
- The snapshot timestamp (`start_ts` of the implicit or explicit
  transaction). All pages of a single cursor sequence are
  consistent against the same snapshot.
- The frontier state at the boundary of the previous page.

Cursors are valid for the MVCC retention window — typically seven
days. After that the underlying snapshot may be reclaimed, and a
subsequent call returns `OUT_OF_RETENTION`.

---

## 6. Examples <a name="examples"></a>

### 6.1 Insert, traverse, commit — all in one transaction

```graphql
# 1. Begin a serializable transaction.
mutation Begin {
  beginTransaction(isolation: SERIALIZABLE, timeoutMs: 5000) {
    txId
    startTs { physical, logical }
    nodeId
  }
}

# 2. Insert two vertices and an edge.
mutation Insert($tx: TxHandleInput!) {
  alice: createVertex(tx: $tx, input: {
    type: "Person"
    properties: [{ key: "name", value: "Alice" }]
  }) { id }
  bob: createVertex(tx: $tx, input: {
    type: "Person"
    properties: [{ key: "name", value: "Bob" }]
  }) { id }
  knows: createEdge(tx: $tx, input: {
    from: 1, to: 2, edgeType: "KNOWS", weight: 1.0
  }) { from, to }
}

# 3. Traverse from inside the same transaction; sees the writes
#    you just made.
query Snapshot($tx: TxHandleInput!) {
  traverse(tx: $tx, from: 1, depth: 1, edgeTypes: ["KNOWS"]) {
    id, type, properties { key, value }
  }
}

# 4. Commit. Returns the wall-clock commit timestamp.
mutation Done($tx: TxHandleInput!) {
  commitTransaction(tx: $tx) { ok, commitTs { physical } }
}
```

### 6.2 Time-travel read

```graphql
query AsOf {
  vertex(id: 42, at: { physical: 1700000000000, logical: 0 }) {
    id
    type
    properties { key, value }
    updatedAt { physical }
  }
}
```

Returns the vertex as it was at the specified HLC, or
`OUT_OF_RETENTION` if the timestamp falls outside the retention
window.

### 6.3 KNN with a metadata filter

```graphql
query Similar {
  knn(
    embedding: [0.1, 0.2, 0.3, ... ]
    k: 20
    filter: { predicate: { country: "UK" } }
  ) {
    id
    type
    properties { key, value }
  }
}
```

The HNSW index produces candidates by vector distance; the
`predicate` filter is applied lazily on the candidate set.

### 6.4 Aggregation pipeline

```graphql
query CountByCountry {
  aggregate(pipeline: {
    match:   { type: "Person" }
    groupBy: ["country"]
    measure: [
      { op: COUNT, alias: "people" },
      { op: AVG, field: "age", alias: "avgAge" }
    ]
  }) {
    groups {
      key   { key, value }
      values { key, value }
    }
  }
}
```

The pipeline compiles to a sequence of gRPC `Aggregate` calls;
the gateway's cost-based optimiser pushes the `match` predicate
down to the shard's storage layer.

### 6.5 Cancelling a slow traversal

GraphQL: simply abort the HTTP request; the gateway propagates
the cancellation as a gRPC `Cancelled` to the node.

gRPC: cancel the call context. The node's traversal loop polls a
`CancellationToken` on every batch and unwinds cleanly when
cancellation is observed.
