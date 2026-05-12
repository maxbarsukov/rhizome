package io.rhizome.chrysalis

import kotlinx.serialization.Serializable

/**
 * Immutable description of the graph schema at a single version.
 * Unknown type lookups return null; the validator layer decides whether
 * that is a hard error, so this DTO stays dumb and round-trips arbitrary
 * historical versions without failing to parse.
 */
@Serializable
data class SchemaDocument(
    val version: Long,
    val vertexTypes: List<VertexTypeSchema> = emptyList(),
    val edgeTypes: List<EdgeTypeSchema> = emptyList(),
) {
    init {
        require(version >= 0) { "schema version must be non-negative (got $version)" }
        val vDupes = vertexTypes.groupingBy { it.name }.eachCount().filterValues { it > 1 }.keys
        require(vDupes.isEmpty()) { "duplicate vertex type names: $vDupes" }
        val eDupes = edgeTypes.groupingBy { it.name }.eachCount().filterValues { it > 1 }.keys
        require(eDupes.isEmpty()) { "duplicate edge type names: $eDupes" }
    }

    fun vertexType(name: String): VertexTypeSchema? = vertexTypes.firstOrNull { it.name == name }

    fun edgeType(name: String): EdgeTypeSchema? = edgeTypes.firstOrNull { it.name == name }

    companion object {
        val EMPTY: SchemaDocument = SchemaDocument(version = 0)
    }
}

@Serializable
data class VertexTypeSchema(
    val name: String,
    val fields: List<FieldSchema> = emptyList(),
) {
    init {
        require(name.isNotBlank()) { "vertex type name must not be blank" }
        val dupes = fields.groupingBy { it.name }.eachCount().filterValues { it > 1 }.keys
        require(dupes.isEmpty()) { "duplicate field names in vertex type '$name': $dupes" }
    }
}

@Serializable
data class EdgeTypeSchema(
    val name: String,
    val fields: List<FieldSchema> = emptyList(),
) {
    init {
        require(name.isNotBlank()) { "edge type name must not be blank" }
        val dupes = fields.groupingBy { it.name }.eachCount().filterValues { it > 1 }.keys
        require(dupes.isEmpty()) { "duplicate field names in edge type '$name': $dupes" }
    }
}

@Serializable
data class FieldSchema(
    val name: String,
    val type: FieldType,
    val required: Boolean = false,
) {
    init {
        require(name.isNotBlank()) { "field name must not be blank" }
    }
}

/** Supported property-value shapes; mirrors the `PropertyValue` oneof variants. */
@Serializable
enum class FieldType {
    STRING,
    INT,
    BOOL,
    DOUBLE,
    TIMESTAMP,
    VECTOR,
    STRING_LIST,
    GEO_POINT,
}
