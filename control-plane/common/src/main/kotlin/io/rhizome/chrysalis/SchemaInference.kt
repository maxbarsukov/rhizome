package io.rhizome.chrysalis

import io.rhizome.proto.v1.Edge
import io.rhizome.proto.v1.Property
import io.rhizome.proto.v1.PropertyValue
import io.rhizome.proto.v1.Vertex

/**
 * Rule-based schema inference. Kotlin/Rust implementations must agree on the
 * algorithm and defaults so node and control plane reach the same schema from
 * the same sample.
 *
 * Rules:
 *  - type proposed only if records >= [InferenceConfig.minRecordsPerType]
 *  - field proposed only if at least one record carries a set wire value
 *  - field required iff presence frequency >= [InferenceConfig.requiredThreshold]
 *  - wire type: unanimous, otherwise resolved per [AmbiguousPolicy]
 */
object SchemaInference {

    /** Output is sorted (by type and field name) so two runs produce byte-identical JSON. */
    fun inferVertexTypes(
        sample: List<Vertex>,
        cfg: InferenceConfig = InferenceConfig.DEFAULT,
    ): List<VertexTypeSchema> {
        val byType = sortedMapOf<String, MutableList<List<Property>>>()
        for (v in sample) {
            byType.getOrPut(v.vertexType) { mutableListOf() }.add(v.propertiesList)
        }
        return byType.mapNotNull { (name, records) ->
            if (records.size < cfg.minRecordsPerType) return@mapNotNull null
            VertexTypeSchema(name = name, fields = inferFields(records, cfg))
        }
    }

    /** Infer edge-type declarations from a sample. Mirrors [inferVertexTypes]. */
    fun inferEdgeTypes(
        sample: List<Edge>,
        cfg: InferenceConfig = InferenceConfig.DEFAULT,
    ): List<EdgeTypeSchema> {
        val byType = sortedMapOf<String, MutableList<List<Property>>>()
        for (e in sample) {
            byType.getOrPut(e.edgeType) { mutableListOf() }.add(e.propertiesList)
        }
        return byType.mapNotNull { (name, records) ->
            if (records.size < cfg.minRecordsPerType) return@mapNotNull null
            EdgeTypeSchema(name = name, fields = inferFields(records, cfg))
        }
    }

    private fun inferFields(
        records: List<List<Property>>,
        cfg: InferenceConfig,
    ): List<FieldSchema> {
        val stats = sortedMapOf<String, FieldStats>()
        val total = records.size.toDouble()

        for (props in records) {
            for (p in props) {
                val wire = wireType(p.value) ?: continue
                val entry = stats.getOrPut(p.name) { FieldStats() }
                entry.countPresent += 1
                entry.typesSeen.merge(wire, 1, Int::plus)
            }
        }

        val out = mutableListOf<FieldSchema>()
        for ((name, s) in stats) {
            val fieldType = resolveType(s.typesSeen, cfg.ambiguousPolicy) ?: continue
            val required = s.countPresent.toDouble() / total >= cfg.requiredThreshold
            out += FieldSchema(name = name, type = fieldType, required = required)
        }
        return out
    }

    private fun resolveType(
        typesSeen: Map<FieldType, Int>,
        policy: AmbiguousPolicy,
    ): FieldType? = when {
        typesSeen.isEmpty() -> null
        typesSeen.size == 1 -> typesSeen.keys.first()
        else -> when (policy) {
            AmbiguousPolicy.SKIP -> null
            // Ties broken by FieldType.ordinal so the result is stable across runs.
            AmbiguousPolicy.MAJORITY_WINS ->
                typesSeen.entries
                    .maxWithOrNull(
                        compareBy<Map.Entry<FieldType, Int>> { it.value }
                            .thenByDescending { it.key.ordinal },
                    )
                    ?.key
        }
    }

    private fun wireType(value: PropertyValue): FieldType? = when (value.valueCase) {
        PropertyValue.ValueCase.STR_VAL -> FieldType.STRING
        PropertyValue.ValueCase.INT_VAL -> FieldType.INT
        PropertyValue.ValueCase.BOOL_VAL -> FieldType.BOOL
        PropertyValue.ValueCase.DOUBLE_VAL -> FieldType.DOUBLE
        PropertyValue.ValueCase.TIMESTAMP_MS -> FieldType.TIMESTAMP
        PropertyValue.ValueCase.VECTOR_VAL -> FieldType.VECTOR
        PropertyValue.ValueCase.STR_LIST -> FieldType.STRING_LIST
        PropertyValue.ValueCase.GEO_VAL -> FieldType.GEO_POINT
        PropertyValue.ValueCase.VALUE_NOT_SET, null -> null
    }

    private class FieldStats(
        var countPresent: Int = 0,
        val typesSeen: MutableMap<FieldType, Int> = sortedMapOf(),
    )
}

/** Defaults: requiredThreshold=0.95, minRecordsPerType=10, ambiguousPolicy=SKIP. */
data class InferenceConfig(
    val requiredThreshold: Double,
    val minRecordsPerType: Int,
    val ambiguousPolicy: AmbiguousPolicy,
) {
    init {
        require(requiredThreshold in 0.0..1.0) {
            "requiredThreshold must be in [0.0, 1.0]; got $requiredThreshold"
        }
        require(minRecordsPerType >= 0) {
            "minRecordsPerType must be non-negative; got $minRecordsPerType"
        }
    }

    companion object {
        val DEFAULT: InferenceConfig = InferenceConfig(
            requiredThreshold = 0.95,
            minRecordsPerType = 10,
            ambiguousPolicy = AmbiguousPolicy.SKIP,
        )
    }
}

/** How to resolve a field whose wire type disagrees across records. */
enum class AmbiguousPolicy {
    /** Drop the field from the inferred type (safe default). */
    SKIP,

    /** Pick the most-frequent wire type; ties broken by enum ordinal. */
    MAJORITY_WINS,
}
