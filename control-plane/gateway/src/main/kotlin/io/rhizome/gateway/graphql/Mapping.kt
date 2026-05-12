package io.rhizome.gateway.graphql

import io.rhizome.proto.v1.Direction as ProtoDirection
import io.rhizome.proto.v1.Edge as ProtoEdge
import io.rhizome.proto.v1.Hlc as ProtoHlc
import io.rhizome.proto.v1.IsolationLevel as ProtoIsolationLevel
import io.rhizome.proto.v1.Property as ProtoProperty
import io.rhizome.proto.v1.PropertyValue as ProtoPropertyValue
import io.rhizome.proto.v1.TxHandle as ProtoTxHandle
import io.rhizome.proto.v1.Vertex as ProtoVertex

// Proto <-> loose Map<String, Any?> for graphql-java data fetchers. The GraphQL
// surface is intentionally narrower than the proto: vector / timestamp_ms / str_list /
// geo property values aren't exposed (return null on read, rejected on write).

fun vertexToMap(vertex: ProtoVertex): Map<String, Any?> = mapOf(
    "id" to vertex.id,
    "type" to vertex.vertexType,
    "properties" to vertex.propertiesList.map(::propertyToMap),
)

fun edgeToMap(edge: ProtoEdge): Map<String, Any?> = mapOf(
    "from" to edge.from,
    "to" to edge.to,
    "type" to edge.edgeType,
    "weight" to edge.weight,
    "properties" to edge.propertiesList.map(::propertyToMap),
)

private fun propertyToMap(p: ProtoProperty): Map<String, Any?> = mapOf(
    "name" to p.name,
    "value" to protoToPropertyValueMap(p.value),
)

private fun protoToPropertyValueMap(v: ProtoPropertyValue): Map<String, Any?> = when (v.valueCase) {
    ProtoPropertyValue.ValueCase.STR_VAL    -> mapOf("stringValue" to v.strVal)
    ProtoPropertyValue.ValueCase.INT_VAL    -> mapOf("intValue" to v.intVal)
    ProtoPropertyValue.ValueCase.BOOL_VAL   -> mapOf("boolValue" to v.boolVal)
    ProtoPropertyValue.ValueCase.DOUBLE_VAL -> mapOf("doubleValue" to v.doubleVal)
    // Not exposed on the GraphQL surface yet (see Schema.kt).
    ProtoPropertyValue.ValueCase.TIMESTAMP_MS,
    ProtoPropertyValue.ValueCase.VECTOR_VAL,
    ProtoPropertyValue.ValueCase.STR_LIST,
    ProtoPropertyValue.ValueCase.GEO_VAL,
    ProtoPropertyValue.ValueCase.VALUE_NOT_SET,
    null,
    -> emptyMap()
}

fun directionFromGraphQl(value: Any?): ProtoDirection = when (value) {
    "IN"  -> ProtoDirection.DIRECTION_IN
    "BOTH" -> ProtoDirection.DIRECTION_BOTH
    "OUT", null -> ProtoDirection.DIRECTION_OUT
    else -> throw IllegalArgumentException("unknown direction: $value")
}

/** Accepts Long, Number, or numeric String for id (lenient for smoke tests). */
@Suppress("UNCHECKED_CAST")
fun inputToVertex(input: Map<String, Any?>): ProtoVertex {
    val id = requireLong(input["id"], "VertexInput.id")
    val type = input["type"] as? String
        ?: throw IllegalArgumentException("VertexInput.type is required")
    val props = (input["properties"] as? List<Map<String, Any?>>).orEmpty()
    val builder = ProtoVertex.newBuilder()
        .setId(id)
        .setVertexType(type)
    for (p in props) builder.addProperties(inputToProperty(p))
    return builder.build()
}

@Suppress("UNCHECKED_CAST")
fun inputToEdge(input: Map<String, Any?>): ProtoEdge {
    val from = requireLong(input["from"], "EdgeInput.from")
    val to = requireLong(input["to"], "EdgeInput.to")
    val type = input["type"] as? String
        ?: throw IllegalArgumentException("EdgeInput.type is required")
    val weight = (input["weight"] as? Number)?.toDouble() ?: 1.0
    val props = (input["properties"] as? List<Map<String, Any?>>).orEmpty()
    val builder = ProtoEdge.newBuilder()
        .setFrom(from)
        .setTo(to)
        .setEdgeType(type)
        .setWeight(weight)
    for (p in props) builder.addProperties(inputToProperty(p))
    return builder.build()
}

@Suppress("UNCHECKED_CAST")
private fun inputToProperty(input: Map<String, Any?>): ProtoProperty {
    val name = input["name"] as? String
        ?: throw IllegalArgumentException("PropertyInput.name is required")
    val value = input["value"] as? Map<String, Any?>
        ?: throw IllegalArgumentException("PropertyInput.value is required")
    return ProtoProperty.newBuilder()
        .setName(name)
        .setValue(inputToPropertyValue(value))
        .build()
}

private fun inputToPropertyValue(input: Map<String, Any?>): ProtoPropertyValue {
    val builder = ProtoPropertyValue.newBuilder()
    val str = input["stringValue"] as? String
    val int = input["intValue"] as? Number
    val bool = input["boolValue"] as? Boolean
    val dbl = input["doubleValue"] as? Number
    // Schema enforces the union, but re-validate here for safety.
    val set = listOfNotNull(str, int, bool, dbl).size
    require(set == 1) {
        "PropertyValueInput must have exactly one field set, got $set"
    }
    if (str != null) builder.strVal = str
    if (int != null) builder.intVal = int.toLong()
    if (bool != null) builder.boolVal = bool
    if (dbl != null) builder.doubleVal = dbl.toDouble()
    return builder.build()
}

private fun requireLong(value: Any?, fieldName: String): Long = when (value) {
    is Number -> value.toLong()
    is String -> value.toLongOrNull()
        ?: throw IllegalArgumentException("$fieldName is not a valid Long: $value")
    else -> throw IllegalArgumentException("$fieldName is required and must be a Long")
}

fun hlcToMap(hlc: ProtoHlc): Map<String, Any?> = mapOf(
    "physical" to hlc.physical,
    "logical" to hlc.logical,
)

fun txHandleToMap(handle: ProtoTxHandle): Map<String, Any?> = mapOf(
    "txId" to handle.txId,
    "startTs" to hlcToMap(handle.startTs),
)

/** Client must echo all three fields verbatim from beginTransaction - never reconstruct startTs. */
fun inputToTxHandle(input: Map<String, Any?>): ProtoTxHandle {
    val txId = requireLong(input["txId"], "TxHandleInput.txId")
    val physical = requireLong(input["startTsPhysical"], "TxHandleInput.startTsPhysical")
    val logical = (input["startTsLogical"] as? Number)?.toInt()
        ?: throw IllegalArgumentException("TxHandleInput.startTsLogical is required and must be an Int")
    return ProtoTxHandle.newBuilder()
        .setTxId(txId)
        .setStartTs(ProtoHlc.newBuilder().setPhysical(physical).setLogical(logical).build())
        .build()
}

/** null collapses to UNSPECIFIED; the node interprets that as its --default-isolation. */
fun isolationFromGraphQl(value: Any?): ProtoIsolationLevel = when (value) {
    null, "UNSPECIFIED" -> ProtoIsolationLevel.ISOLATION_LEVEL_UNSPECIFIED
    "READ_COMMITTED" -> ProtoIsolationLevel.ISOLATION_LEVEL_READ_COMMITTED
    "SNAPSHOT" -> ProtoIsolationLevel.ISOLATION_LEVEL_SNAPSHOT
    "SERIALIZABLE" -> ProtoIsolationLevel.ISOLATION_LEVEL_SERIALIZABLE
    else -> throw IllegalArgumentException("unknown IsolationLevel: $value")
}
