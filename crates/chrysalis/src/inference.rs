//! Rule-based schema inference.
//!
//! Scans a sample of wire-level [`Vertex`]/[`Edge`] records and proposes
//! [`VertexTypeSchema`] / [`EdgeTypeSchema`] declarations based on field
//! frequencies. This is the entry point for the schema-authoring
//! flow:
//!
//! 1. Control plane (or an admin CLI) reads a batch of recent records
//!    from a node.
//! 2. Calls [`infer_vertex_types`] / [`infer_edge_types`] to turn them
//!    into a proposed schema shape.
//! 3. Wraps the result in a new [`crate::SchemaDocument`] at an
//!    advancing version and publishes it through
//!    `EtcdSchemaRegistry.publish`.
//!
//! We intentionally keep this rule-based (frequency + unanimity). The
//! full DBSCAN-style clustering is a future extension that can lean
//! on the ML story.
//!
//! ## Policy
//!
//! * A type is proposed only when we've seen at least
//!   [`InferenceConfig::min_records_per_type`] records of it.
//! * A field is proposed only when at least one record carries a set
//!   wire value for it (unset / `VALUE_NOT_SET` doesn't count).
//! * A field is `required = true` iff the frequency of its *presence*
//!   (any wire type) across records of its type is >=
//!   [`InferenceConfig::required_threshold`].
//! * A field's wire type is:
//!   * the unanimous type, if every record agrees;
//!   * otherwise resolved per [`AmbiguousPolicy`].

use std::collections::BTreeMap;

use rhizome_proto::v1::{property_value::Value, Edge, Property, PropertyValue, Vertex};

use crate::schema::{EdgeTypeSchema, FieldSchema, FieldType, VertexTypeSchema};

/// Knobs for [`infer_vertex_types`] / [`infer_edge_types`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct InferenceConfig {
    /// Minimum fraction of records of a type that must carry a field
    /// for it to land with `required = true`. In `[0.0, 1.0]`.
    pub required_threshold: f64,
    /// Minimum number of records of a type we need to see before
    /// declaring it at all. Below this we silently skip the type.
    pub min_records_per_type: usize,
    /// What to do when different records disagree on the wire type of
    /// the same field.
    pub ambiguous_policy: AmbiguousPolicy,
}

impl Default for InferenceConfig {
    /// Conservative defaults: 95% required-threshold, 10-record floor,
    /// skip-on-ambiguity so we never pin a wire type that would reject
    /// half the sample.
    fn default() -> Self {
        Self {
            required_threshold: 0.95,
            min_records_per_type: 10,
            ambiguous_policy: AmbiguousPolicy::Skip,
        }
    }
}

/// How to resolve a field whose wire type disagrees across records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AmbiguousPolicy {
    /// Drop the field from the inferred type. Safest default - we
    /// never want to pin a wire type that would make valid data look
    /// invalid to the validator.
    Skip,
    /// Pick the most-frequent wire type (mode). On ties, break
    /// alphabetically on the [`FieldType`] variant name so the result
    /// is deterministic across runs.
    MajorityWins,
}

/// Infer vertex-type declarations from a sample.
///
/// Result is sorted by type name and field name for reproducibility -
/// two runs on the same input produce byte-identical output, which
/// matters for the etcd-blob pipeline (idempotent publish).
#[must_use]
pub fn infer_vertex_types(sample: &[Vertex], cfg: &InferenceConfig) -> Vec<VertexTypeSchema> {
    let mut by_type: BTreeMap<&str, Vec<&[Property]>> = BTreeMap::new();
    for v in sample {
        by_type
            .entry(v.vertex_type.as_str())
            .or_default()
            .push(&v.properties);
    }
    by_type
        .into_iter()
        .filter_map(|(name, records)| {
            if records.len() < cfg.min_records_per_type {
                return None;
            }
            Some(VertexTypeSchema {
                name: name.to_owned(),
                fields: infer_fields(&records, cfg),
            })
        })
        .collect()
}

/// Infer edge-type declarations from a sample. See
/// [`infer_vertex_types`] for the algorithm.
#[must_use]
pub fn infer_edge_types(sample: &[Edge], cfg: &InferenceConfig) -> Vec<EdgeTypeSchema> {
    let mut by_type: BTreeMap<&str, Vec<&[Property]>> = BTreeMap::new();
    for e in sample {
        by_type
            .entry(e.edge_type.as_str())
            .or_default()
            .push(&e.properties);
    }
    by_type
        .into_iter()
        .filter_map(|(name, records)| {
            if records.len() < cfg.min_records_per_type {
                return None;
            }
            Some(EdgeTypeSchema {
                name: name.to_owned(),
                fields: infer_fields(&records, cfg),
            })
        })
        .collect()
}

fn infer_fields(records: &[&[Property]], cfg: &InferenceConfig) -> Vec<FieldSchema> {
    // field_name -> { count_present, types_seen: (FieldType -> count) }
    let mut stats: BTreeMap<&str, FieldStats> = BTreeMap::new();
    // `as u32` saturation: sample sizes beyond ~4B records are not
    // realistic for the inference path (control-plane batches are <=100k).
    let total = f64::from(u32::try_from(records.len()).unwrap_or(u32::MAX));

    for props in records {
        for p in *props {
            let Some(value) = p.value.as_ref() else {
                continue;
            };
            let Some(t) = wire_type(value) else {
                continue;
            };
            let entry = stats.entry(p.name.as_str()).or_default();
            entry.count_present += 1;
            *entry.types_seen.entry(t).or_insert(0) += 1;
        }
    }

    let mut out = Vec::new();
    for (name, s) in stats {
        let Some(field_type) = resolve_type(&s.types_seen, cfg.ambiguous_policy) else {
            continue;
        };
        let count = f64::from(u32::try_from(s.count_present).unwrap_or(u32::MAX));
        let required = count / total >= cfg.required_threshold;
        out.push(FieldSchema {
            name: name.to_owned(),
            field_type,
            required,
        });
    }
    out
}

#[derive(Default)]
struct FieldStats {
    count_present: usize,
    types_seen: BTreeMap<FieldType, usize>,
}

fn resolve_type(
    types_seen: &BTreeMap<FieldType, usize>,
    policy: AmbiguousPolicy,
) -> Option<FieldType> {
    match types_seen.len() {
        0 => None,
        1 => types_seen.keys().next().copied(),
        _ => match policy {
            AmbiguousPolicy::Skip => None,
            AmbiguousPolicy::MajorityWins => {
                // Max count; ties broken by the BTreeMap's order, which
                // for FieldType is the enum declaration order - stable
                // and documented (see [`FieldType`]).
                types_seen
                    .iter()
                    .max_by_key(|(ft, count)| (*count, std::cmp::Reverse(*ft)))
                    .map(|(ft, _)| *ft)
            }
        },
    }
}

fn wire_type(v: &PropertyValue) -> Option<FieldType> {
    Some(match v.value.as_ref()? {
        Value::StrVal(_) => FieldType::String,
        Value::IntVal(_) => FieldType::Int,
        Value::BoolVal(_) => FieldType::Bool,
        Value::DoubleVal(_) => FieldType::Double,
        Value::TimestampMs(_) => FieldType::Timestamp,
        Value::VectorVal(_) => FieldType::Vector,
        Value::StrList(_) => FieldType::StringList,
        Value::GeoVal(_) => FieldType::GeoPoint,
    })
}

#[cfg(test)]
#[allow(clippy::cast_sign_loss)]
mod tests {
    use super::*;
    use rhizome_proto::v1::{property_value::Value, GeoPoint};

    fn prop(name: &str, v: Value) -> Property {
        Property {
            name: name.into(),
            value: Some(PropertyValue { value: Some(v) }),
        }
    }

    fn v(id: u64, ty: &str, props: Vec<Property>) -> Vertex {
        Vertex {
            id,
            vertex_type: ty.into(),
            properties: props,
            embedding: None,
            updated_at: None,
        }
    }

    fn cfg(threshold: f64, floor: usize, policy: AmbiguousPolicy) -> InferenceConfig {
        InferenceConfig {
            required_threshold: threshold,
            min_records_per_type: floor,
            ambiguous_policy: policy,
        }
    }

    #[test]
    fn empty_sample_yields_empty_schema() {
        assert!(infer_vertex_types(&[], &InferenceConfig::default()).is_empty());
        assert!(infer_edge_types(&[], &InferenceConfig::default()).is_empty());
    }

    #[test]
    fn type_below_floor_is_dropped() {
        let sample = vec![
            v(1, "user", vec![prop("email", Value::StrVal("a".into()))]),
            v(2, "user", vec![prop("email", Value::StrVal("b".into()))]),
        ];
        let cfg = cfg(0.95, 10, AmbiguousPolicy::Skip);
        assert!(infer_vertex_types(&sample, &cfg).is_empty());
    }

    #[test]
    fn required_threshold_classifies_fields() {
        let mut sample = Vec::new();
        // 10 users - 10 with email, 5 with age.
        for i in 0_i64..10 {
            let mut props = vec![prop("email", Value::StrVal(format!("u{i}@x")))];
            if i < 5 {
                props.push(prop("age", Value::IntVal(i)));
            }
            sample.push(v(i as u64, "user", props));
        }
        let fields = infer_vertex_types(&sample, &cfg(0.95, 10, AmbiguousPolicy::Skip));
        let user = fields.iter().find(|t| t.name == "user").unwrap();

        let email = user.fields.iter().find(|f| f.name == "email").unwrap();
        assert_eq!(email.field_type, FieldType::String);
        assert!(email.required);

        let age = user.fields.iter().find(|f| f.name == "age").unwrap();
        assert_eq!(age.field_type, FieldType::Int);
        assert!(!age.required);
    }

    #[test]
    fn unanimous_wire_type_is_picked() {
        let sample: Vec<_> = (0..10)
            .map(|i| {
                v(
                    i,
                    "place",
                    vec![prop("loc", Value::GeoVal(GeoPoint { lat: 1.0, lon: 2.0 }))],
                )
            })
            .collect();
        let schema = infer_vertex_types(&sample, &cfg(0.5, 10, AmbiguousPolicy::Skip));
        assert_eq!(schema[0].fields[0].field_type, FieldType::GeoPoint);
    }

    #[test]
    fn ambiguous_types_are_skipped_by_default() {
        let mut sample = Vec::new();
        for i in 0_i64..10 {
            let value = if i < 6 {
                Value::StrVal(format!("{i}"))
            } else {
                Value::IntVal(i)
            };
            sample.push(v(i as u64, "mixed", vec![prop("f", value)]));
        }
        let schema = infer_vertex_types(&sample, &cfg(0.5, 10, AmbiguousPolicy::Skip));
        assert!(
            schema[0].fields.is_empty(),
            "ambiguous field must be skipped"
        );
    }

    #[test]
    fn majority_wins_picks_the_mode() {
        let mut sample = Vec::new();
        for i in 0_i64..10 {
            let value = if i < 6 {
                Value::StrVal(format!("{i}"))
            } else {
                Value::IntVal(i)
            };
            sample.push(v(i as u64, "mixed", vec![prop("f", value)]));
        }
        let schema = infer_vertex_types(&sample, &cfg(0.5, 10, AmbiguousPolicy::MajorityWins));
        assert_eq!(schema[0].fields[0].field_type, FieldType::String);
    }

    #[test]
    fn output_is_sorted_for_determinism() {
        // Two types and two fields each, inserted in scrambled order.
        let mut sample = Vec::new();
        for i in 0..10 {
            sample.push(v(
                i,
                "zebra",
                vec![
                    prop("a", Value::StrVal("x".into())),
                    prop("m", Value::IntVal(1)),
                ],
            ));
        }
        for i in 10..20 {
            sample.push(v(
                i,
                "alpha",
                vec![
                    prop("m", Value::IntVal(1)),
                    prop("a", Value::StrVal("x".into())),
                ],
            ));
        }
        let schema = infer_vertex_types(&sample, &cfg(0.5, 10, AmbiguousPolicy::Skip));
        assert_eq!(
            schema.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
            vec!["alpha", "zebra"],
        );
        for t in &schema {
            assert_eq!(
                t.fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
                vec!["a", "m"],
            );
        }
    }

    #[test]
    fn edge_inference_groups_by_edge_type() {
        let es: Vec<_> = (0_i64..10)
            .map(|i| Edge {
                from: i as u64,
                to: (i + 1) as u64,
                edge_type: "FOLLOWS".into(),
                weight: 1.0,
                properties: vec![prop("since", Value::TimestampMs(i))],
                updated_at: None,
            })
            .collect();
        let schema = infer_edge_types(&es, &cfg(0.9, 10, AmbiguousPolicy::Skip));
        assert_eq!(schema.len(), 1);
        assert_eq!(schema[0].name, "FOLLOWS");
        let since = &schema[0].fields[0];
        assert_eq!(since.field_type, FieldType::Timestamp);
        assert!(since.required);
    }
}
