package io.rhizome.chrysalis

import io.rhizome.proto.v1.Edge
import io.rhizome.proto.v1.Property
import io.rhizome.proto.v1.PropertyValue
import io.rhizome.proto.v1.Vertex

/** Locked to (typeName, fieldName) so the gateway can report the offending path. */
sealed class ValidationError {
    abstract val typeName: String
    abstract val fieldName: String
    abstract fun message(): String

    data class MissingRequiredField(
        override val typeName: String,
        override val fieldName: String,
    ) : ValidationError() {
        override fun message(): String = "type '$typeName' requires field '$fieldName'"
    }

    data class TypeMismatch(
        override val typeName: String,
        override val fieldName: String,
        val expected: FieldType,
        val actual: FieldType,
    ) : ValidationError() {
        override fun message(): String =
            "field '$typeName.$fieldName' expected $expected, got $actual"
    }

    data class UnsetValue(
        override val typeName: String,
        override val fieldName: String,
    ) : ValidationError() {
        override fun message(): String =
            "field '$typeName.$fieldName' has no value set"
    }
}

/**
 * Stateless validator. The schema is additive (open records):
 *  - unknown types and extra fields are permitted;
 *  - declared types pin their required fields and field types;
 *  - every declared field is absent-and-optional or present-with-matching-type.
 */
class Validator(private val registry: SchemaRegistry) {
    fun check(vertex: Vertex): List<ValidationError> {
        val schema = registry.current().vertexType(vertex.vertexType) ?: return emptyList()
        return checkProperties(schema.name, schema.fields, vertex.propertiesList)
    }

    fun check(edge: Edge): List<ValidationError> {
        val schema = registry.current().edgeType(edge.edgeType) ?: return emptyList()
        return checkProperties(schema.name, schema.fields, edge.propertiesList)
    }

    private fun checkProperties(
        typeName: String,
        fields: List<FieldSchema>,
        props: List<Property>,
    ): List<ValidationError> {
        val byName = props.associateBy { it.name }
        val errors = mutableListOf<ValidationError>()
        for (f in fields) {
            val prop = byName[f.name]
            if (prop == null) {
                if (f.required) {
                    errors += ValidationError.MissingRequiredField(typeName, f.name)
                }
                continue
            }
            val actual = wireFieldType(prop.value)
            if (actual == null) {
                errors += ValidationError.UnsetValue(typeName, f.name)
            } else if (actual != f.type) {
                errors += ValidationError.TypeMismatch(typeName, f.name, f.type, actual)
            }
        }
        return errors
    }

    private fun wireFieldType(value: PropertyValue): FieldType? = when (value.valueCase) {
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
}
