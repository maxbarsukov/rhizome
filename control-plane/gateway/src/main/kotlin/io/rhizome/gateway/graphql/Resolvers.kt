package io.rhizome.gateway.graphql

import io.rhizome.chrysalis.InMemorySchemaRegistry
import io.rhizome.chrysalis.SchemaRegistry
import io.rhizome.chrysalis.ValidationError
import io.rhizome.chrysalis.Validator
import io.rhizome.gateway.routing.RoutingException
import io.rhizome.gateway.routing.ShardRouter
import io.rhizome.proto.v1.AbortTxRequest
import io.rhizome.proto.v1.AggValue
import io.rhizome.proto.v1.AggregateRequest
import io.rhizome.proto.v1.Aggregator
import io.rhizome.proto.v1.AggregatorKind
import io.rhizome.proto.v1.BeginTxRequest
import io.rhizome.proto.v1.CommitTxRequest
import io.rhizome.proto.v1.CreateEdgeRequest
import io.rhizome.proto.v1.CreateVertexRequest
import io.rhizome.proto.v1.DeleteEdgeRequest
import io.rhizome.proto.v1.DeleteMode
import io.rhizome.proto.v1.DeleteVertexRequest
import io.rhizome.proto.v1.GetVertexRequest
import io.rhizome.proto.v1.RestoreEdgeRequest
import io.rhizome.proto.v1.RestoreVertexRequest
import io.rhizome.proto.v1.TraversePaginatedRequest
import io.rhizome.proto.v1.TraverseRequest
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.guava.await
import kotlinx.coroutines.withContext
import io.rhizome.proto.v1.Direction as ProtoDirection
import io.rhizome.proto.v1.Vertex as ProtoVertex

// Tx RPCs (Begin/Commit/Abort) have no vertex id - all routed to shard 0.
// Follow-up RPCs under the same handle must hit the same node (TxRegistry is node-local).
private const val TX_ROUTING_VERTEX_ID: Long = 0L

/**
 * GraphQL resolvers: arg -> proto -> shard route -> gRPC -> map response.
 * RoutingException is translated to ResolverException so the Ktor handler
 * can pick a targeted HTTP status without leaking gRPC internals.
 */
class Resolvers(
    private val router: ShardRouter,
    schemaRegistry: SchemaRegistry = InMemorySchemaRegistry(),
) {
    private val validator = Validator(schemaRegistry)

    suspend fun vertex(id: Long, tx: Map<String, Any?>? = null): Map<String, Any?>? {
        val route = routeOrFail(id)
        val builder = GetVertexRequest.newBuilder().setId(id)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val resp = route.stub.getVertex(builder.build()).await()
        // Missing vertex comes back as default-instance Vertex (id=0, type=""); GraphQL returns null.
        if (!resp.hasVertex() || resp.vertex == ProtoVertex.getDefaultInstance()) return null
        return vertexToMap(resp.vertex)
    }

    suspend fun traverse(
        from: Long,
        direction: Any?,
        depth: Int,
        edgeTypes: List<String>,
        tx: Map<String, Any?>? = null,
    ): List<Map<String, Any?>> {
        if (depth < 0) throw ResolverException.badRequest("depth must be >= 0")
        val route = routeOrFail(from)
        val builder = TraverseRequest.newBuilder()
            .setStart(from)
            .setDirection(protoDirection(direction))
            .setMaxDepth(depth)
            .addAllEdgeTypes(edgeTypes)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val req = builder.build()
        // `Traverse` is server-streaming. graphql-java wants a plain
        // List<Map>, not a Flow - and the schema has no subscription
        // type (subscriptions are a future extension). We drain the
        // iterator on an IO-dispatcher
        // thread so the Ktor event loop doesn't block on gRPC I/O,
        // capped at [TRAVERSE_HARD_CAP] to bound memory.
        return withContext(Dispatchers.IO) {
            val out = ArrayList<Map<String, Any?>>()
            val iter = route.blockingStub.traverse(req)
            while (iter.hasNext()) {
                if (out.size >= TRAVERSE_HARD_CAP) break
                out.add(vertexToMap(iter.next()))
            }
            out
        }
    }

    /**
     * Cursor pagination over a traverse source. The opaque pageToken embeds an
     * MVCC snapshot ts + offset; the node reopens the tx at that snapshot and
     * resumes, so concurrent writers between pages don't perturb the walk.
     */
    suspend fun traversePaginated(
        from: Long,
        direction: Any?,
        depth: Int,
        edgeTypes: List<String>,
        limit: Int,
        pageToken: String,
        tx: Map<String, Any?>? = null,
    ): Map<String, Any?> {
        if (depth < 0) throw ResolverException.badRequest("depth must be >= 0")
        if (limit <= 0) throw ResolverException.badRequest("limit must be > 0")
        val route = routeOrFail(from)
        val source = TraverseRequest.newBuilder()
            .setStart(from)
            .setDirection(protoDirection(direction))
            .setMaxDepth(depth)
            .addAllEdgeTypes(edgeTypes)
            .build()
        val builder = TraversePaginatedRequest.newBuilder()
            .setSource(source)
            .setLimit(limit)
            .setPageToken(pageToken)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val resp = route.stub.traversePaginated(builder.build()).await()
        return mapOf(
            "vertices" to resp.verticesList.map(::vertexToMap),
            "nextPageToken" to resp.nextPageToken,
        )
    }

    // ---- transaction lifecycle -----------------------------------

    suspend fun beginTransaction(isolation: Any?): Map<String, Any?> {
        val route = routeOrFail(TX_ROUTING_VERTEX_ID)
        val req = BeginTxRequest.newBuilder()
            .setIsolation(isolationFromGraphQl(isolation))
            .build()
        val resp = route.stub.beginTx(req).await()
        return txHandleToMap(resp.tx)
    }

    suspend fun commitTransaction(tx: Map<String, Any?>): Map<String, Any?> {
        val handle = inputToTxHandle(tx)
        val route = routeOrFail(TX_ROUTING_VERTEX_ID)
        val req = CommitTxRequest.newBuilder().setTx(handle).build()
        val resp = route.stub.commitTx(req).await()
        return hlcToMap(resp.commitTs)
    }

    suspend fun abortTransaction(tx: Map<String, Any?>): Boolean {
        val handle = inputToTxHandle(tx)
        val route = routeOrFail(TX_ROUTING_VERTEX_ID)
        val req = AbortTxRequest.newBuilder().setTx(handle).build()
        route.stub.abortTx(req).await() // empty response; errors -> StatusException
        return true
    }

    private fun protoDirection(raw: Any?): ProtoDirection = when (raw) {
        null -> ProtoDirection.DIRECTION_OUT
        is ProtoDirection -> raw
        else -> when (raw.toString().uppercase()) {
            "IN" -> ProtoDirection.DIRECTION_IN
            "BOTH" -> ProtoDirection.DIRECTION_BOTH
            else -> ProtoDirection.DIRECTION_OUT
        }
    }

    suspend fun createVertex(input: Map<String, Any?>, tx: Map<String, Any?>? = null): Map<String, Any?> {
        val vertex = inputToVertex(input)
        rejectIfInvalid(validator.check(vertex))
        val route = routeOrFail(vertex.id)
        val builder = CreateVertexRequest.newBuilder().setVertex(vertex)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val resp = route.stub.createVertex(builder.build()).await()
        return vertexToMap(resp.vertex)
    }

    suspend fun createEdge(input: Map<String, Any?>, tx: Map<String, Any?>? = null): Map<String, Any?> {
        val edge = inputToEdge(input)
        rejectIfInvalid(validator.check(edge))
        // Routed by `from` - leader of that shard owns the outbound index.
        val route = routeOrFail(edge.from)
        val builder = CreateEdgeRequest.newBuilder().setEdge(edge)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val resp = route.stub.createEdge(builder.build()).await()
        return edgeToMap(resp.edge)
    }

    suspend fun deleteVertex(id: Long, cascade: Boolean, tx: Map<String, Any?>? = null): Boolean {
        val route = routeOrFail(id)
        val builder = DeleteVertexRequest.newBuilder()
            .setId(id)
            .setMode(if (cascade) DeleteMode.DELETE_MODE_CASCADE else DeleteMode.DELETE_MODE_RESTRICT)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        return route.stub.deleteVertex(builder.build()).await().deleted
    }

    suspend fun deleteEdge(
        from: Long,
        to: Long,
        edgeType: String,
        purge: Boolean,
        tx: Map<String, Any?>? = null,
    ): Boolean {
        val route = routeOrFail(from)
        val builder = DeleteEdgeRequest.newBuilder()
            .setFrom(from)
            .setTo(to)
            .setEdgeType(edgeType)
            .setPurge(purge)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        return route.stub.deleteEdge(builder.build()).await().deleted
    }

    suspend fun restoreVertex(id: Long, tx: Map<String, Any?>? = null): Map<String, Any?>? {
        val route = routeOrFail(id)
        val builder = RestoreVertexRequest.newBuilder().setId(id)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val resp = route.stub.restoreVertex(builder.build()).await()
        if (!resp.hasVertex() || resp.vertex == ProtoVertex.getDefaultInstance()) return null
        return vertexToMap(resp.vertex)
    }

    suspend fun restoreEdge(
        from: Long,
        to: Long,
        edgeType: String,
        tx: Map<String, Any?>? = null,
    ): Map<String, Any?>? {
        val route = routeOrFail(from)
        val builder = RestoreEdgeRequest.newBuilder()
            .setFrom(from)
            .setTo(to)
            .setEdgeType(edgeType)
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val resp = route.stub.restoreEdge(builder.build()).await()
        if (!resp.hasEdge()) return null
        return edgeToMap(resp.edge)
    }

    suspend fun aggregate(
        source: Map<String, Any?>,
        aggregators: List<Map<String, Any?>>,
        groupBy: String,
        tx: Map<String, Any?>? = null,
    ): List<Map<String, Any?>> {
        if (aggregators.isEmpty()) {
            throw ResolverException.badRequest("aggregate: aggregators list must not be empty")
        }
        val from = (source["from"] as Number).toLong()
        val route = routeOrFail(from)
        val depth = (source["depth"] as? Number)?.toInt() ?: 1
        if (depth < 0) throw ResolverException.badRequest("aggregate.source.depth must be >= 0")
        val edgeTypes = (source["edgeTypes"] as? List<*>)?.filterIsInstance<String>().orEmpty()
        val direction = source["direction"]
        val traverseSource = TraverseRequest.newBuilder()
            .setStart(from)
            .setDirection(protoDirection(direction))
            .setMaxDepth(depth)
            .addAllEdgeTypes(edgeTypes)
            .build()
        val builder = AggregateRequest.newBuilder()
            .setSource(traverseSource)
            .setGroupBy(groupBy)
        for (raw in aggregators) {
            val kind = aggregatorKindFromGraphQl(raw["kind"])
            val agg = Aggregator.newBuilder().setKind(kind)
            (raw["property"] as? String)?.let { agg.property = it }
            builder.addAggregators(agg.build())
        }
        if (tx != null) builder.tx = inputToTxHandle(tx)
        val resp = route.stub.aggregate(builder.build()).await()
        return resp.rowsList.map(::aggregateRowToMap)
    }

    private fun aggregatorKindFromGraphQl(raw: Any?): AggregatorKind = when (raw) {
        null -> throw ResolverException.badRequest("aggregator.kind is required")
        is AggregatorKind -> raw
        else -> when (raw.toString().uppercase()) {
            "COUNT" -> AggregatorKind.AGGREGATOR_KIND_COUNT
            "SUM" -> AggregatorKind.AGGREGATOR_KIND_SUM
            "AVG" -> AggregatorKind.AGGREGATOR_KIND_AVG
            "MIN" -> AggregatorKind.AGGREGATOR_KIND_MIN
            "MAX" -> AggregatorKind.AGGREGATOR_KIND_MAX
            else -> throw ResolverException.badRequest("unknown AggregatorKind: $raw")
        }
    }

    private fun aggregateRowToMap(row: io.rhizome.proto.v1.AggregateRow): Map<String, Any?> = mapOf(
        "key" to if (row.hasKey()) aggValueToMap(row.key) else null,
        "values" to row.valuesList.map(::aggValueToMap),
    )

    private fun aggValueToMap(v: AggValue): Map<String, Any?> = mapOf(
        "stringValue" to if (v.hasStrVal()) v.strVal else null,
        "intValue" to if (v.hasIntVal()) v.intVal else null,
        "boolValue" to if (v.hasBoolVal()) v.boolVal else null,
        "doubleValue" to if (v.hasDoubleVal()) v.doubleVal else null,
        "timestampMs" to if (v.hasTimestampMs()) v.timestampMs else null,
    )

    private suspend fun routeOrFail(vertexId: Long): ShardRouter.Route = try {
        router.route(vertexId)
    } catch (e: RoutingException) {
        throw ResolverException.unavailable(e.message ?: "routing failed")
    }

    private fun rejectIfInvalid(errors: List<ValidationError>) {
        if (errors.isEmpty()) return
        throw ResolverException.badRequest(
            "schema validation failed: " + errors.joinToString("; ") { it.message() },
        )
    }
}

/** Resolver-side signal; the Ktor handler maps it to an HTTP status while keeping the GraphQL envelope. */
class ResolverException(val httpStatus: Int, message: String) : RuntimeException(message) {
    companion object {
        fun unavailable(message: String): ResolverException =
            ResolverException(503, message)

        fun badRequest(message: String): ResolverException =
            ResolverException(400, message)
    }
}
