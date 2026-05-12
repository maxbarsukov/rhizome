package io.rhizome.gateway.graphql

// Schema-first SDL for the gateway's GraphQL surface. Mirrors the proto definitions
// in api.proto (see Mapping.kt for the translation). Data fetchers are attached in SchemaBuilder.
const val TRAVERSE_HARD_CAP: Int = 1_000

val GraphQlSdl: String = """
    scalar Long

    enum Direction { OUT IN BOTH }

    "Transaction isolation level. UNSPECIFIED falls back to the node's `--default-isolation` (per-node config), which itself defaults to SNAPSHOT."
    enum IsolationLevel {
      UNSPECIFIED
      READ_COMMITTED
      SNAPSHOT
      SERIALIZABLE
    }

    "Hybrid Logical Clock - physical (epoch-ms) plus a logical tiebreaker."
    type Hlc {
      physical: Long!
      logical: Int!
    }

    "Opaque session handle for an interactive transaction. Echo the entire object back into mutations / queries via TxHandleInput to thread the call through the session-bound transaction."
    type TxHandle {
      txId: Long!
      startTs: Hlc!
    }

    input TxHandleInput {
      txId: Long!
      startTsPhysical: Long!
      startTsLogical: Int!
    }

    type Property {
      name: String!
      value: PropertyValue!
    }

    type PropertyValue {
      stringValue: String
      intValue: Long
      boolValue: Boolean
      doubleValue: Float
    }

    type Vertex {
      id: Long!
      type: String!
      properties: [Property!]!
    }

    type Edge {
      from: Long!
      to: Long!
      type: String!
      weight: Float!
      properties: [Property!]!
    }

    input PropertyValueInput {
      stringValue: String
      intValue: Long
      boolValue: Boolean
      doubleValue: Float
    }

    input PropertyInput {
      name: String!
      value: PropertyValueInput!
    }

    input VertexInput {
      id: Long!
      type: String!
      properties: [PropertyInput!] = []
    }

    input EdgeInput {
      from: Long!
      to: Long!
      type: String!
      weight: Float = 1.0
      properties: [PropertyInput!] = []
    }

    type TraversePage {
      vertices: [Vertex!]!
      "Empty when the walk is exhausted (caller stops paging)."
      nextPageToken: String!
    }

    "Aggregation operator applied over a traversal source."
    enum AggregatorKind { COUNT SUM AVG MIN MAX }

    input AggregatorInput {
      kind: AggregatorKind!
      "Required for SUM/AVG/MIN/MAX; ignored for COUNT."
      property: String
    }

    "Opaque traversal source. Used inside `aggregate` and `traversePaginated` chaining."
    input TraverseSourceInput {
      from: Long!
      direction: Direction = OUT
      depth: Int = 1
      edgeTypes: [String!] = []
    }

    "Scalar aggregator output. Exactly one of {string,int,bool,double,timestampMs} is non-null; all null means SQL-style NULL (empty group bucket or no observation)."
    type AggValue {
      stringValue: String
      intValue: Long
      boolValue: Boolean
      doubleValue: Float
      timestampMs: Long
    }

    type AggregateRow {
      "Group key; null when the request is ungrouped."
      key: AggValue
      "One value per aggregator in request order."
      values: [AggValue!]!
    }

    type Query {
      "Optional `tx` threads the read through the session's transaction so the lookup respects its MVCC snapshot and lock probe. Without `tx` - autocommit read against latest snapshot."
      vertex(id: Long!, tx: TxHandleInput): Vertex
      "Optional `tx` pins traversal to the session's `start_ts`."
      traverse(from: Long!, direction: Direction = OUT, depth: Int = 1, edgeTypes: [String!] = [], tx: TxHandleInput): [Vertex!]!
      "Snapshot-pinned cursor pagination. Page 1 sends an empty pageToken; subsequent pages reuse the previous response's nextPageToken so all pages read under the same MVCC edge snapshot. Concurrent writers between pages do not perturb the visit order. Optional `tx` makes the cursor's snapshot match the session's `start_ts`."
      traversePaginated(from: Long!, direction: Direction = OUT, depth: Int = 1, edgeTypes: [String!] = [], limit: Int!, pageToken: String = "", tx: TxHandleInput): TraversePage!
      "Aggregation over a BFS source. COUNT ignores `property`; SUM/AVG/MIN/MAX require a scalar property. `groupBy` is optional; an empty string means ungrouped (single row). `tx` pins the underlying traversal to the session's `start_ts`."
      aggregate(source: TraverseSourceInput!, aggregators: [AggregatorInput!]!, groupBy: String = "", tx: TxHandleInput): [AggregateRow!]!
    }

    type Mutation {
      "Open an interactive transaction. The returned handle must be echoed into every subsequent tx-bound call until commitTransaction / abortTransaction. UNSPECIFIED isolation maps to the node's `--default-isolation`."
      beginTransaction(isolation: IsolationLevel = UNSPECIFIED): TxHandle!
      "Returns the commit timestamp (server-assigned Hlc)."
      commitTransaction(tx: TxHandleInput!): Hlc!
      "Returns true on success; idempotent - aborting an already-finalised tx surfaces FailedPrecondition."
      abortTransaction(tx: TxHandleInput!): Boolean!

      "Optional `tx` buffers the write in the session's transaction; commit lands on `commitTransaction`. Without `tx` - autocommit through raft."
      createVertex(input: VertexInput!, tx: TxHandleInput): Vertex!
      createEdge(input: EdgeInput!, tx: TxHandleInput): Edge!
      deleteVertex(id: Long!, cascade: Boolean = true, tx: TxHandleInput): Boolean!
      "Edge soft-delete by default (purge=false). Cascade does not apply to edges."
      deleteEdge(from: Long!, to: Long!, edgeType: String!, purge: Boolean = false, tx: TxHandleInput): Boolean!
      "Restore from tombstone. Returns null when no live tombstone exists for the identity (already restored, never deleted, or TTL expired)."
      restoreVertex(id: Long!, tx: TxHandleInput): Vertex
      restoreEdge(from: Long!, to: Long!, edgeType: String!, tx: TxHandleInput): Edge
    }
""".trimIndent()
