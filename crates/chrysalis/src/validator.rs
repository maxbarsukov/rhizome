//! Stateless schema validator.
//!
//! Policy matches `io.rhizome.chrysalis.Validator` on the Kotlin side
//! - unknown types and unknown fields round-trip silently, required
//! declared fields must be present and their wire type must match.

use rhizome_proto::v1::{Edge, Property, PropertyValue, Vertex};
use serde::{Deserialize, Serialize};

use crate::registry::SchemaRegistry;
use crate::schema::{FieldSchema, FieldType};

/// A single violation detected by [`Validator`]. Every error is pinned
/// to a specific `(type_name, field_name)` so the gateway / node can
/// surface the exact path in a 4xx response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ValidationError {
    /// Required declared field is absent from the wire record.
    MissingRequiredField {
        /// Name of the declared type that requires the field.
        type_name: String,
        /// Name of the missing field.
        field_name: String,
    },
    /// Declared field is present but its wire variant doesn't match
    /// the declared [`FieldType`].
    TypeMismatch {
        /// Name of the declared type.
        type_name: String,
        /// Name of the offending field.
        field_name: String,
        /// What the schema required.
        expected: FieldType,
        /// What was actually on the wire.
        actual: FieldType,
    },
    /// Declared field is present but the `PropertyValue.value` oneof
    /// is unset - distinguishes "I sent an empty value" from "I sent
    /// the wrong variant".
    UnsetValue {
        /// Name of the declared type.
        type_name: String,
        /// Name of the offending field.
        field_name: String,
    },
}

impl ValidationError {
    /// Human-readable one-liner, useful for propagating into gRPC
    /// `Status::invalid_argument` or GraphQL `errors[].message`.
    #[must_use]
    pub fn message(&self) -> String {
        match self {
            Self::MissingRequiredField {
                type_name,
                field_name,
            } => format!("type '{type_name}' requires field '{field_name}'"),
            Self::TypeMismatch {
                type_name,
                field_name,
                expected,
                actual,
            } => format!("field '{type_name}.{field_name}' expected {expected:?}, got {actual:?}"),
            Self::UnsetValue {
                type_name,
                field_name,
            } => format!("field '{type_name}.{field_name}' has no value set"),
        }
    }
}

/// Stateless validator bound to a [`SchemaRegistry`]. Consults
/// `registry.current()` on every call - lock-free, safe to share.
pub struct Validator<R: SchemaRegistry> {
    registry: R,
}

impl<R: SchemaRegistry> Validator<R> {
    /// Wrap a registry. Cheap; no I/O.
    pub const fn new(registry: R) -> Self {
        Self { registry }
    }

    /// Borrow the underlying registry (handy for tests that want to
    /// push new schema snapshots mid-flight).
    pub const fn registry(&self) -> &R {
        &self.registry
    }

    /// Validate a vertex against the current snapshot. Returns an
    /// empty vec when the record passes (unknown type -> pass).
    #[must_use]
    pub fn check_vertex(&self, vertex: &Vertex) -> Vec<ValidationError> {
        let snap = self.registry.current();
        let Some(t) = snap.vertex_type(&vertex.vertex_type) else {
            return Vec::new();
        };
        check_properties(&t.name, &t.fields, &vertex.properties)
    }

    /// Validate an edge against the current snapshot.
    #[must_use]
    pub fn check_edge(&self, edge: &Edge) -> Vec<ValidationError> {
        let snap = self.registry.current();
        let Some(t) = snap.edge_type(&edge.edge_type) else {
            return Vec::new();
        };
        check_properties(&t.name, &t.fields, &edge.properties)
    }
}

fn check_properties(
    type_name: &str,
    fields: &[FieldSchema],
    props: &[Property],
) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    for f in fields {
        let Some(p) = props.iter().find(|p| p.name == f.name) else {
            if f.required {
                errors.push(ValidationError::MissingRequiredField {
                    type_name: type_name.to_owned(),
                    field_name: f.name.clone(),
                });
            }
            continue;
        };
        let Some(value) = p.value.as_ref() else {
            errors.push(ValidationError::UnsetValue {
                type_name: type_name.to_owned(),
                field_name: f.name.clone(),
            });
            continue;
        };
        let Some(actual) = wire_field_type(value) else {
            errors.push(ValidationError::UnsetValue {
                type_name: type_name.to_owned(),
                field_name: f.name.clone(),
            });
            continue;
        };
        if actual != f.field_type {
            errors.push(ValidationError::TypeMismatch {
                type_name: type_name.to_owned(),
                field_name: f.name.clone(),
                expected: f.field_type,
                actual,
            });
        }
    }
    errors
}

fn wire_field_type(value: &PropertyValue) -> Option<FieldType> {
    use rhizome_proto::v1::property_value::Value;
    match value.value.as_ref()? {
        Value::StrVal(_) => Some(FieldType::String),
        Value::IntVal(_) => Some(FieldType::Int),
        Value::BoolVal(_) => Some(FieldType::Bool),
        Value::DoubleVal(_) => Some(FieldType::Double),
        Value::TimestampMs(_) => Some(FieldType::Timestamp),
        Value::VectorVal(_) => Some(FieldType::Vector),
        Value::StrList(_) => Some(FieldType::StringList),
        Value::GeoVal(_) => Some(FieldType::GeoPoint),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::InMemorySchemaRegistry;
    use crate::schema::{SchemaDocument, VertexTypeSchema};
    use rhizome_proto::v1::{property_value::Value, GeoPoint, Property, PropertyValue, Vertex};

    fn sample_schema() -> SchemaDocument {
        SchemaDocument::new(
            1,
            vec![VertexTypeSchema {
                name: "User".into(),
                fields: vec![
                    FieldSchema {
                        name: "email".into(),
                        field_type: FieldType::String,
                        required: true,
                    },
                    FieldSchema {
                        name: "home".into(),
                        field_type: FieldType::GeoPoint,
                        required: false,
                    },
                ],
            }],
            vec![],
        )
        .unwrap()
    }

    fn prop(name: &str, v: Value) -> Property {
        Property {
            name: name.into(),
            value: Some(PropertyValue { value: Some(v) }),
        }
    }

    fn user(id: u64, props: Vec<Property>) -> Vertex {
        Vertex {
            id,
            vertex_type: "User".into(),
            properties: props,
            embedding: None,
            updated_at: None,
        }
    }

    #[test]
    fn happy_path_with_geo_point_passes() {
        let reg = InMemorySchemaRegistry::new(sample_schema());
        let v = user(
            1,
            vec![
                prop("email", Value::StrVal("a@b.c".into())),
                prop(
                    "home",
                    Value::GeoVal(GeoPoint {
                        lat: 55.75,
                        lon: 37.61,
                    }),
                ),
            ],
        );
        assert!(Validator::new(reg).check_vertex(&v).is_empty());
    }

    #[test]
    fn missing_required_is_reported() {
        let reg = InMemorySchemaRegistry::new(sample_schema());
        let v = user(1, vec![]);
        let errs = Validator::new(reg).check_vertex(&v);
        assert_eq!(
            errs,
            vec![ValidationError::MissingRequiredField {
                type_name: "User".into(),
                field_name: "email".into()
            }]
        );
    }

    #[test]
    fn geo_point_type_mismatch_reported() {
        let reg = InMemorySchemaRegistry::new(sample_schema());
        let v = user(
            1,
            vec![
                prop("email", Value::StrVal("a@b.c".into())),
                // Declared GEO_POINT, sending string.
                prop("home", Value::StrVal("55.75,37.61".into())),
            ],
        );
        assert_eq!(
            Validator::new(reg).check_vertex(&v),
            vec![ValidationError::TypeMismatch {
                type_name: "User".into(),
                field_name: "home".into(),
                expected: FieldType::GeoPoint,
                actual: FieldType::String,
            }]
        );
    }

    #[test]
    fn unknown_vertex_type_passes_open_records() {
        let reg = InMemorySchemaRegistry::new(sample_schema());
        let v = Vertex {
            id: 1,
            vertex_type: "Ghost".into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        };
        assert!(Validator::new(reg).check_vertex(&v).is_empty());
    }

    #[test]
    fn extra_field_on_declared_type_passes() {
        let reg = InMemorySchemaRegistry::new(sample_schema());
        let v = user(
            1,
            vec![
                prop("email", Value::StrVal("a@b.c".into())),
                prop("nickname", Value::StrVal("al".into())),
            ],
        );
        assert!(Validator::new(reg).check_vertex(&v).is_empty());
    }

    #[test]
    fn unset_property_value_distinguished() {
        let reg = InMemorySchemaRegistry::new(sample_schema());
        let v = user(
            1,
            vec![Property {
                name: "email".into(),
                value: Some(PropertyValue { value: None }),
            }],
        );
        assert_eq!(
            Validator::new(reg).check_vertex(&v),
            vec![ValidationError::UnsetValue {
                type_name: "User".into(),
                field_name: "email".into()
            }]
        );
    }

    #[test]
    fn hot_swap_via_registry_takes_effect_immediately() {
        let reg = InMemorySchemaRegistry::new(sample_schema());
        let v = user(1, vec![prop("email", Value::StrVal("a@b.c".into()))]);
        assert!(Validator::new(reg.clone()).check_vertex(&v).is_empty());

        // Make `phone` required - validation must flip without rebuilding.
        let mut updated = sample_schema();
        updated.version = 2;
        updated.vertex_types[0].fields.push(FieldSchema {
            name: "phone".into(),
            field_type: FieldType::String,
            required: true,
        });
        reg.set(updated);

        assert_eq!(
            Validator::new(reg).check_vertex(&v),
            vec![ValidationError::MissingRequiredField {
                type_name: "User".into(),
                field_name: "phone".into()
            }]
        );
    }
}
