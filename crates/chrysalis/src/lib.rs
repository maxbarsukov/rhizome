//! `chrysalis` - schema evolution, validation, and versioned schema
//! registry for rhizome.
//!
//! The Rust and Kotlin implementations must agree bit-for-bit on the JSON
//! representation of [`SchemaDocument`] - the authoritative copy lives in
//! etcd and is read by both planes.
//!
//! Surface:
//!
//! * [`SchemaDocument`] - immutable typed description of vertex/edge
//!   shapes at one version;
//! * [`Validator`] - stateless checker that verifies wire-level
//!   [`rhizome_proto::v1::Vertex`] / [`Edge`] against a registry
//!   snapshot;
//! * [`SchemaRegistry`] - trait offering `current()` + `watch()`
//!   (watch is push-based; the in-memory impl uses a `tokio::sync::watch`
//!   channel);
//! * [`VersionedStore`] - etcd-free, in-memory representation of the
//!   versioned layout (Git-like DAG). The live etcd-backed registry
//!   lives on the control plane; nodes only consume, not author, schemas;
//! * [`infer_vertex_types`] / [`infer_edge_types`] - rule-based
//!   inference of vertex/edge type declarations from a sample of wire
//!   records.
//!
//! What this crate does **not** do:
//!
//! * Speak etcd - that's the control plane's job (Kotlin). This crate
//!   stays transport-free so node-side tests stay hermetic.
//! * Perform DBSCAN-style schema clustering or *online migration* -
//!   those are future extensions in separate modules.
//!
//! [`Edge`]: rhizome_proto::v1::Edge

#![warn(missing_docs)]

pub mod inference;
pub mod registry;
pub mod schema;
pub mod validator;
pub mod version;

pub use inference::{infer_edge_types, infer_vertex_types, AmbiguousPolicy, InferenceConfig};
pub use registry::{InMemorySchemaRegistry, SchemaRegistry};
pub use schema::{
    EdgeTypeSchema, FieldSchema, FieldType, SchemaBuildError, SchemaDocument, VertexTypeSchema,
};
pub use validator::{ValidationError, Validator};
pub use version::{SchemaVersion, VersionedStore, VersionedStoreError};
