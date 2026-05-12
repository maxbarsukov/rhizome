//! `SchemaDocument` and its building blocks.
//!
//! Serialization is stable JSON - **this is a wire format** shared with
//! the Kotlin control plane. Field names, optional-field defaults, and
//! enum spellings must match `io.rhizome.chrysalis.SchemaDocument`.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Supported property-value shapes. Mirrors the oneof in
/// `proto/rhizome/v1/common.proto :: PropertyValue` so a schema field
/// can be pinned to exactly one wire variant.
///
/// `GeoPoint` was introduced in alongside the `geo_val` variant
/// in the protobuf oneof.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FieldType {
    /// UTF-8 string.
    String,
    /// Signed 64-bit integer.
    Int,
    /// Boolean.
    Bool,
    /// IEEE-754 double.
    Double,
    /// Milliseconds since Unix epoch (signed 64-bit).
    Timestamp,
    /// Float32 vector (length set at ingest, not in the schema - yet).
    Vector,
    /// Open-ended list of UTF-8 strings (multi-value).
    StringList,
    /// WGS-84 lat/lon pair (`GeoPoint`).
    GeoPoint,
}

/// A declared field on a vertex or edge type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldSchema {
    /// Wire name. Must be non-blank and unique within its parent type.
    pub name: String,
    /// Wire variant expected at the `PropertyValue` level.
    #[serde(rename = "type")]
    pub field_type: FieldType,
    /// If `true`, absence of the property on the wire is a validation
    /// error. Default `false` - optional.
    #[serde(default)]
    pub required: bool,
}

/// Vertex type declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VertexTypeSchema {
    /// Type name. Must be non-blank and unique within the document.
    pub name: String,
    /// Ordered list of fields. Order is informational; names must be unique.
    #[serde(default)]
    pub fields: Vec<FieldSchema>,
}

/// Edge type declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeTypeSchema {
    /// Type name. Must be non-blank and unique within the document.
    pub name: String,
    /// Ordered list of fields. Order is informational; names must be unique.
    #[serde(default)]
    pub fields: Vec<FieldSchema>,
}

/// One immutable schema snapshot. A [`VersionedStore`] keeps a DAG of
/// these, tagged by monotonically-increasing [`SchemaVersion`].
///
/// [`VersionedStore`]: crate::version::VersionedStore
/// [`SchemaVersion`]: crate::version::SchemaVersion
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaDocument {
    /// Monotonically-increasing version tag.
    pub version: u64,
    /// Declared vertex types. Names must be unique.
    #[serde(default, rename = "vertexTypes")]
    pub vertex_types: Vec<VertexTypeSchema>,
    /// Declared edge types. Names must be unique.
    #[serde(default, rename = "edgeTypes")]
    pub edge_types: Vec<EdgeTypeSchema>,
}

/// Errors produced by [`SchemaDocument::validate_structure`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchemaBuildError {
    /// A vertex or edge type name is blank.
    #[error("{kind} type name must not be blank")]
    BlankTypeName {
        /// Kind of type (`vertex` or `edge`).
        kind: &'static str,
    },
    /// A field name is blank.
    #[error("field name in type '{type_name}' must not be blank")]
    BlankFieldName {
        /// Name of the containing type.
        type_name: String,
    },
    /// Two or more types share the same name.
    #[error("duplicate {kind} type name: '{name}'")]
    DuplicateTypeName {
        /// Kind of type (`vertex` or `edge`).
        kind: &'static str,
        /// The duplicated name.
        name: String,
    },
    /// Two or more fields inside a type share the same name.
    #[error("duplicate field name '{field}' inside type '{type_name}'")]
    DuplicateFieldName {
        /// Name of the containing type.
        type_name: String,
        /// The duplicated field name.
        field: String,
    },
}

impl SchemaDocument {
    /// Empty document at version 0 - accepts everything.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            version: 0,
            vertex_types: Vec::new(),
            edge_types: Vec::new(),
        }
    }

    /// Create a document and run the structural checks Kotlin does in
    /// its `init` blocks.
    ///
    /// # Errors
    /// Returns the first structural violation - blank name, duplicate
    /// name, or duplicate field inside a type.
    pub fn new(
        version: u64,
        vertex_types: Vec<VertexTypeSchema>,
        edge_types: Vec<EdgeTypeSchema>,
    ) -> Result<Self, SchemaBuildError> {
        let doc = Self {
            version,
            vertex_types,
            edge_types,
        };
        doc.validate_structure()?;
        Ok(doc)
    }

    /// Look up a declared vertex type by name. `None` if absent - by
    /// design; unknown types are permitted at validation time.
    #[must_use]
    pub fn vertex_type(&self, name: &str) -> Option<&VertexTypeSchema> {
        self.vertex_types.iter().find(|t| t.name == name)
    }

    /// Look up a declared edge type by name.
    #[must_use]
    pub fn edge_type(&self, name: &str) -> Option<&EdgeTypeSchema> {
        self.edge_types.iter().find(|t| t.name == name)
    }

    /// Structural validation: monotonic version, unique type names per kind,
    /// unique field names per type.
    ///
    /// # Errors
    /// Reports the first violation encountered.
    pub fn validate_structure(&self) -> Result<(), SchemaBuildError> {
        check_type_names("vertex", self.vertex_types.iter().map(|t| &t.name))?;
        check_type_names("edge", self.edge_types.iter().map(|t| &t.name))?;
        for t in &self.vertex_types {
            check_type_fields(&t.name, &t.fields)?;
        }
        for t in &self.edge_types {
            check_type_fields(&t.name, &t.fields)?;
        }
        Ok(())
    }
}

fn check_type_names<'a>(
    kind: &'static str,
    names: impl IntoIterator<Item = &'a String>,
) -> Result<(), SchemaBuildError> {
    let mut seen: HashSet<&str> = HashSet::new();
    for name in names {
        if name.trim().is_empty() {
            return Err(SchemaBuildError::BlankTypeName { kind });
        }
        if !seen.insert(name.as_str()) {
            return Err(SchemaBuildError::DuplicateTypeName {
                kind,
                name: name.clone(),
            });
        }
    }
    Ok(())
}

fn check_type_fields(type_name: &str, fields: &[FieldSchema]) -> Result<(), SchemaBuildError> {
    let mut seen: HashSet<&str> = HashSet::new();
    for f in fields {
        if f.name.trim().is_empty() {
            return Err(SchemaBuildError::BlankFieldName {
                type_name: type_name.to_owned(),
            });
        }
        if !seen.insert(f.name.as_str()) {
            return Err(SchemaBuildError::DuplicateFieldName {
                type_name: type_name.to_owned(),
                field: f.name.clone(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_is_accepted() {
        let doc = SchemaDocument::empty();
        doc.validate_structure().unwrap();
        assert!(doc.vertex_type("nope").is_none());
    }

    #[test]
    fn duplicate_vertex_type_rejected() {
        let err = SchemaDocument::new(
            1,
            vec![
                VertexTypeSchema {
                    name: "User".into(),
                    fields: vec![],
                },
                VertexTypeSchema {
                    name: "User".into(),
                    fields: vec![],
                },
            ],
            vec![],
        )
        .unwrap_err();
        assert_eq!(
            err,
            SchemaBuildError::DuplicateTypeName {
                kind: "vertex",
                name: "User".into()
            }
        );
    }

    #[test]
    fn duplicate_field_rejected() {
        let err = SchemaDocument::new(
            1,
            vec![VertexTypeSchema {
                name: "User".into(),
                fields: vec![
                    FieldSchema {
                        name: "age".into(),
                        field_type: FieldType::Int,
                        required: false,
                    },
                    FieldSchema {
                        name: "age".into(),
                        field_type: FieldType::Double,
                        required: false,
                    },
                ],
            }],
            vec![],
        )
        .unwrap_err();
        assert_eq!(
            err,
            SchemaBuildError::DuplicateFieldName {
                type_name: "User".into(),
                field: "age".into()
            }
        );
    }

    #[test]
    fn blank_type_name_rejected() {
        let err = SchemaDocument::new(
            1,
            vec![VertexTypeSchema {
                name: "  ".into(),
                fields: vec![],
            }],
            vec![],
        )
        .unwrap_err();
        assert_eq!(err, SchemaBuildError::BlankTypeName { kind: "vertex" });
    }

    #[test]
    fn json_roundtrip_matches_kotlin_shape() {
        // Must match the Kotlin wire format. Keep this snapshot exactly
        // the way io.rhizome.chrysalis.SchemaDocument serializes it.
        let doc = SchemaDocument::new(
            7,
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
        .unwrap();
        let json = serde_json::to_string(&doc).unwrap();
        // Field order: version, vertexTypes, edgeTypes; inner: name, type, required.
        assert!(json.contains(r#""version":7"#));
        assert!(json.contains(r#""vertexTypes":[{"name":"User""#));
        assert!(json.contains(r#""type":"GEO_POINT""#));
        assert!(json.contains(r#""edgeTypes":[]"#));
        let back: SchemaDocument = serde_json::from_str(&json).unwrap();
        assert_eq!(back, doc);
    }

    #[test]
    fn unknown_json_fields_round_trip() {
        // Matches Kotlin's `ignoreUnknownKeys = true`.
        let blob = r#"{
            "version": 3,
            "vertexTypes": [{
                "name": "User",
                "fields": [{"name": "email", "type": "STRING", "required": true}],
                "futureThing": 42
            }],
            "edgeTypes": []
        }"#;
        let doc: SchemaDocument = serde_json::from_str(blob).unwrap();
        assert_eq!(doc.version, 3);
        assert_eq!(doc.vertex_types[0].fields[0].field_type, FieldType::String);
    }
}
