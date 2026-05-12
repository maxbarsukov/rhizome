//! Aggregation pipeline.
//!
//! Runs a set of aggregation operators (`Count`, `Sum`, `Avg`, `Min`,
//! `Max`) over a stream of vertices, optionally partitioned by a
//! property (`GROUP BY`). The module is intentionally pure - it takes
//! an iterator of vertices (or is fed one-at-a-time via
//! [`AggregatePipeline::observe`]) and does no I/O itself. Callers
//! compose it with [`crate::traversal::traverse`] or any other source.
//!
//! ## Semantics
//!
//! * `Count`: number of vertices observed (regardless of whether they
//!   have the aggregated property). When grouped, this is per-group.
//! * `Sum`/`Avg`/`Min`/`Max`: read a numeric property by name. Vertices
//!   without the property, or with a non-numeric value, are skipped
//!   for that operator only. If no vertex in the (sub)group contributes,
//!   the result is [`AggValue::Null`].
//! * `Avg` preserves float semantics: accumulator is `f64`.
//! * `GROUP BY` uses the property value as the key. Vertices without
//!   the group-by property fall into a single `Null` bucket - NULL
//!   groups are valid, matching ANSI SQL.
//! * Output rows are sorted by group key for determinism.
//!
//! ## Non-goals (current query plane)
//!
//! * Window functions, `HAVING`, multi-key grouping, percentile/median -
//!   purely additive surface; can be layered on without breaking
//!   existing callers when needed.
//! * Aggregation over edges - current query plane streams vertices;
//!   edges appear through the traversal's edge filter, not as a result
//!   stream.

use std::collections::BTreeMap;

use rhizome_proto::v1::{property_value::Value as PV, PropertyValue, Vertex};

use crate::error::{PathError, Result};

/// One aggregation operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Aggregator {
    /// Count observed vertices.
    Count,
    /// Sum of a numeric property.
    Sum(String),
    /// Arithmetic mean of a numeric property.
    Avg(String),
    /// Minimum of a numeric property.
    Min(String),
    /// Maximum of a numeric property.
    Max(String),
}

/// Scalar value emitted by an aggregator.
///
/// `Int` and `Float` are kept distinct so we don't widen `i64` sums
/// into `f64` and lose precision on large integer inputs. `Sum`/`Min`/
/// `Max` preserve the input type family when all observations were the
/// same; mixed int+float groups are coerced to `Float`. `Avg` is always
/// `Float`.
#[derive(Debug, Clone, PartialEq)]
pub enum AggValue {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
    Timestamp(i64),
}

impl AggValue {
    /// Render as a short human string. Useful for debug dumps and tests.
    #[must_use]
    pub fn to_display(&self) -> String {
        match self {
            Self::Null => "null".into(),
            Self::Int(i) => i.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Bool(b) => b.to_string(),
            Self::Str(s) => s.clone(),
            Self::Timestamp(ms) => format!("ts:{ms}"),
        }
    }
}

/// Spec for an aggregation run.
#[derive(Debug, Clone, Default)]
pub struct AggregateSpec {
    pub ops: Vec<Aggregator>,
    pub group_by: Option<String>,
}

impl AggregateSpec {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn op(mut self, op: Aggregator) -> Self {
        self.ops.push(op);
        self
    }

    #[must_use]
    pub fn group_by(mut self, prop: impl Into<String>) -> Self {
        self.group_by = Some(prop.into());
        self
    }
}

/// One output row of [`AggregateResult`].
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateRow {
    /// Group key. `None` for an ungrouped run; `Some(Null)` for a group
    /// of vertices that lacked the group-by property.
    pub key: Option<AggValue>,
    /// One value per op in [`AggregateSpec::ops`], in order.
    pub values: Vec<AggValue>,
}

/// Full aggregation output.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateResult {
    pub rows: Vec<AggregateRow>,
}

/// Streaming aggregator. Feed vertices one at a time via
/// [`AggregatePipeline::observe`], then call [`AggregatePipeline::finish`].
///
/// The one-shot [`aggregate`] helper wraps this.
pub struct AggregatePipeline {
    spec: AggregateSpec,
    // Keyed by normalized group key. For ungrouped, a single entry at
    // `GroupKey::Null`.
    groups: BTreeMap<GroupKey, GroupState>,
}

impl AggregatePipeline {
    #[must_use]
    pub fn new(spec: AggregateSpec) -> Self {
        Self {
            spec,
            groups: BTreeMap::new(),
        }
    }

    /// Record one vertex into the pipeline. Numeric ops silently skip
    /// vertices missing the target property; they still count toward
    /// `Count`.
    pub fn observe(&mut self, v: &Vertex) -> Result<()> {
        let key = match &self.spec.group_by {
            None => GroupKey::Null,
            Some(prop) => match find_prop(v, prop) {
                Some(pv) => GroupKey::from_property(pv)?,
                None => GroupKey::Null,
            },
        };
        let state = self
            .groups
            .entry(key)
            .or_insert_with(|| GroupState::new(self.spec.ops.len()));
        state.count += 1;
        for (idx, op) in self.spec.ops.iter().enumerate() {
            match op {
                Aggregator::Count => {}
                Aggregator::Sum(prop)
                | Aggregator::Avg(prop)
                | Aggregator::Min(prop)
                | Aggregator::Max(prop) => {
                    if let Some(pv) = find_prop(v, prop) {
                        if let Some(n) = Numeric::from_property(pv) {
                            state.slots[idx].observe_numeric(n, op);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn finish(self) -> AggregateResult {
        let ungrouped = self.spec.group_by.is_none();
        let mut rows: Vec<AggregateRow> = Vec::with_capacity(self.groups.len());
        for (key, state) in self.groups {
            let values: Vec<AggValue> = self
                .spec
                .ops
                .iter()
                .enumerate()
                .map(|(idx, op)| match op {
                    Aggregator::Count => {
                        AggValue::Int(i64::try_from(state.count).unwrap_or(i64::MAX))
                    }
                    _ => state.slots[idx].finalize(op),
                })
                .collect();
            let key_out = if ungrouped {
                None
            } else {
                Some(key.into_agg_value())
            };
            rows.push(AggregateRow {
                key: key_out,
                values,
            });
        }

        if ungrouped && rows.is_empty() {
            // Zero-row ungrouped input: emit a single row with count=0
            // and NULL for everything else. Matches SQL's
            // `SELECT COUNT(*), SUM(x) FROM t WHERE 1=0` shape.
            let values = self
                .spec
                .ops
                .iter()
                .map(|op| match op {
                    Aggregator::Count => AggValue::Int(0),
                    _ => AggValue::Null,
                })
                .collect();
            rows.push(AggregateRow { key: None, values });
        }

        AggregateResult { rows }
    }
}

/// Run `spec` over all vertices in `iter` and return the result.
pub fn aggregate<'a, I>(iter: I, spec: &AggregateSpec) -> Result<AggregateResult>
where
    I: IntoIterator<Item = &'a Vertex>,
{
    let mut pipe = AggregatePipeline::new(spec.clone());
    for v in iter {
        pipe.observe(v)?;
    }
    Ok(pipe.finish())
}

// ---------------------------------------------------------------------
// Internals
// ---------------------------------------------------------------------

fn find_prop<'a>(v: &'a Vertex, name: &str) -> Option<&'a PropertyValue> {
    v.properties
        .iter()
        .find(|p| p.name == name)
        .and_then(|p| p.value.as_ref())
}

/// Normalised numeric, kept in its input family (int vs float) so we
/// can preserve precision when all inputs are integral.
#[derive(Debug, Clone, Copy)]
enum Numeric {
    Int(i64),
    Float(f64),
}

impl Numeric {
    fn from_property(pv: &PropertyValue) -> Option<Self> {
        match pv.value.as_ref()? {
            PV::IntVal(i) => Some(Self::Int(*i)),
            PV::DoubleVal(f) => Some(Self::Float(*f)),
            PV::TimestampMs(ms) => Some(Self::Int(*ms)),
            _ => None,
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn as_f64(self) -> f64 {
        match self {
            // Widening i64 -> f64 is lossy past 2^53; acceptable for
            // aggregation - if callers need exact-precision sums over
            // huge integers, they should use Sum (which stays integral
            // until mixed input forces coercion).
            Self::Int(i) => i as f64,
            Self::Float(f) => f,
        }
    }
}

/// Internal accumulator for one (group, op) pair. `Count` is tracked on
/// `GroupState.count` directly, not here.
#[derive(Debug, Clone)]
struct Slot {
    // Sum: running accumulator. Kept int as long as all inputs were int.
    sum: Option<Numeric>,
    // Avg: separate because it always coerces to f64 and needs a count.
    avg_sum: f64,
    avg_count: u64,
    // Min/Max.
    min: Option<Numeric>,
    max: Option<Numeric>,
}

impl Slot {
    fn new() -> Self {
        Self {
            sum: None,
            avg_sum: 0.0,
            avg_count: 0,
            min: None,
            max: None,
        }
    }

    fn observe_numeric(&mut self, n: Numeric, op: &Aggregator) {
        match op {
            Aggregator::Sum(_) => {
                self.sum = Some(match self.sum {
                    None => n,
                    Some(Numeric::Int(a)) => match n {
                        Numeric::Int(b) => Numeric::Int(a.saturating_add(b)),
                        #[allow(clippy::cast_precision_loss)]
                        Numeric::Float(b) => Numeric::Float(a as f64 + b),
                    },
                    Some(Numeric::Float(a)) => Numeric::Float(a + n.as_f64()),
                });
            }
            Aggregator::Avg(_) => {
                self.avg_sum += n.as_f64();
                self.avg_count += 1;
            }
            Aggregator::Min(_) => {
                self.min = Some(match self.min {
                    None => n,
                    Some(cur) => {
                        if n.as_f64() < cur.as_f64() {
                            n
                        } else {
                            cur
                        }
                    }
                });
            }
            Aggregator::Max(_) => {
                self.max = Some(match self.max {
                    None => n,
                    Some(cur) => {
                        if n.as_f64() > cur.as_f64() {
                            n
                        } else {
                            cur
                        }
                    }
                });
            }
            Aggregator::Count => {}
        }
    }

    fn finalize(&self, op: &Aggregator) -> AggValue {
        match op {
            Aggregator::Count => unreachable!("Count handled at group level"),
            Aggregator::Sum(_) => match self.sum {
                None => AggValue::Null,
                Some(Numeric::Int(i)) => AggValue::Int(i),
                Some(Numeric::Float(f)) => AggValue::Float(f),
            },
            Aggregator::Avg(_) => {
                if self.avg_count == 0 {
                    AggValue::Null
                } else {
                    #[allow(clippy::cast_precision_loss)]
                    let n = self.avg_count as f64;
                    AggValue::Float(self.avg_sum / n)
                }
            }
            Aggregator::Min(_) => match self.min {
                None => AggValue::Null,
                Some(Numeric::Int(i)) => AggValue::Int(i),
                Some(Numeric::Float(f)) => AggValue::Float(f),
            },
            Aggregator::Max(_) => match self.max {
                None => AggValue::Null,
                Some(Numeric::Int(i)) => AggValue::Int(i),
                Some(Numeric::Float(f)) => AggValue::Float(f),
            },
        }
    }
}

#[derive(Debug, Clone)]
struct GroupState {
    count: u64,
    slots: Vec<Slot>,
}

impl GroupState {
    fn new(n_ops: usize) -> Self {
        Self {
            count: 0,
            slots: (0..n_ops).map(|_| Slot::new()).collect(),
        }
    }
}

/// Hashable + orderable group key. Uses float-bit-pattern for floats so
/// we stay `Eq + Ord`; groups of `NaN` merge (acceptable for group-by).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum GroupKey {
    Null,
    Bool(bool),
    Int(i64),
    FloatBits(u64),
    Str(String),
    Timestamp(i64),
}

impl GroupKey {
    fn from_property(pv: &PropertyValue) -> Result<Self> {
        let Some(v) = pv.value.as_ref() else {
            return Ok(Self::Null);
        };
        Ok(match v {
            PV::StrVal(s) => Self::Str(s.clone()),
            PV::IntVal(i) => Self::Int(*i),
            PV::DoubleVal(f) => Self::FloatBits(f.to_bits()),
            PV::BoolVal(b) => Self::Bool(*b),
            PV::TimestampMs(ms) => Self::Timestamp(*ms),
            PV::VectorVal(_) | PV::StrList(_) | PV::GeoVal(_) => {
                return Err(PathError::InvalidQuery(
                    "group_by only supports scalar properties (str/int/double/bool/timestamp)"
                        .into(),
                ));
            }
        })
    }

    fn into_agg_value(self) -> AggValue {
        match self {
            Self::Null => AggValue::Null,
            Self::Bool(b) => AggValue::Bool(b),
            Self::Int(i) => AggValue::Int(i),
            Self::FloatBits(bits) => AggValue::Float(f64::from_bits(bits)),
            Self::Str(s) => AggValue::Str(s),
            Self::Timestamp(ms) => AggValue::Timestamp(ms),
        }
    }
}

#[cfg(test)]
#[allow(clippy::useless_vec)] // keep tests explicit - readability > -1 allocation
mod tests {
    use super::*;
    use rhizome_proto::v1::{Property, PropertyValue};

    fn prop(name: &str, value: PV) -> Property {
        Property {
            name: name.into(),
            value: Some(PropertyValue { value: Some(value) }),
        }
    }

    fn vertex_with(id: u64, ty: &str, props: Vec<Property>) -> Vertex {
        Vertex {
            id,
            vertex_type: ty.into(),
            properties: props,
            embedding: None,
            updated_at: None,
        }
    }

    #[test]
    fn count_over_all_vertices_ungrouped() {
        let verts = vec![
            vertex_with(1, "Person", vec![]),
            vertex_with(2, "Person", vec![]),
            vertex_with(3, "Bot", vec![]),
        ];
        let spec = AggregateSpec::new().op(Aggregator::Count);
        let r = aggregate(verts.iter(), &spec).unwrap();
        assert_eq!(r.rows.len(), 1);
        assert_eq!(r.rows[0].key, None);
        assert_eq!(r.rows[0].values, vec![AggValue::Int(3)]);
    }

    #[test]
    fn sum_avg_min_max_over_int_property() {
        let verts = vec![
            vertex_with(1, "X", vec![prop("age", PV::IntVal(20))]),
            vertex_with(2, "X", vec![prop("age", PV::IntVal(30))]),
            vertex_with(3, "X", vec![prop("age", PV::IntVal(40))]),
        ];
        let spec = AggregateSpec::new()
            .op(Aggregator::Sum("age".into()))
            .op(Aggregator::Avg("age".into()))
            .op(Aggregator::Min("age".into()))
            .op(Aggregator::Max("age".into()));
        let r = aggregate(verts.iter(), &spec).unwrap();
        assert_eq!(r.rows.len(), 1);
        let row = &r.rows[0];
        assert_eq!(row.values[0], AggValue::Int(90)); // Sum: stays int
        assert_eq!(row.values[1], AggValue::Float(30.0)); // Avg: always float
        assert_eq!(row.values[2], AggValue::Int(20));
        assert_eq!(row.values[3], AggValue::Int(40));
    }

    #[test]
    fn mixed_int_float_sum_widens_to_float() {
        let verts = vec![
            vertex_with(1, "X", vec![prop("w", PV::IntVal(10))]),
            vertex_with(2, "X", vec![prop("w", PV::DoubleVal(0.5))]),
        ];
        let r = aggregate(
            verts.iter(),
            &AggregateSpec::new().op(Aggregator::Sum("w".into())),
        )
        .unwrap();
        assert_eq!(r.rows[0].values[0], AggValue::Float(10.5));
    }

    #[test]
    fn group_by_property_splits_into_rows() {
        let verts = vec![
            vertex_with(
                1,
                "X",
                vec![
                    prop("team", PV::StrVal("red".into())),
                    prop("pts", PV::IntVal(10)),
                ],
            ),
            vertex_with(
                2,
                "X",
                vec![
                    prop("team", PV::StrVal("red".into())),
                    prop("pts", PV::IntVal(5)),
                ],
            ),
            vertex_with(
                3,
                "X",
                vec![
                    prop("team", PV::StrVal("blue".into())),
                    prop("pts", PV::IntVal(7)),
                ],
            ),
        ];
        let spec = AggregateSpec::new()
            .op(Aggregator::Count)
            .op(Aggregator::Sum("pts".into()))
            .group_by("team");
        let r = aggregate(verts.iter(), &spec).unwrap();
        assert_eq!(r.rows.len(), 2);
        // BTreeMap sorts keys lex; "blue" < "red".
        assert_eq!(r.rows[0].key, Some(AggValue::Str("blue".into())));
        assert_eq!(r.rows[0].values, vec![AggValue::Int(1), AggValue::Int(7)]);
        assert_eq!(r.rows[1].key, Some(AggValue::Str("red".into())));
        assert_eq!(r.rows[1].values, vec![AggValue::Int(2), AggValue::Int(15)]);
    }

    #[test]
    fn missing_property_yields_null_but_count_still_includes() {
        let verts = vec![
            vertex_with(1, "X", vec![prop("age", PV::IntVal(50))]),
            vertex_with(2, "X", vec![]), // no "age"
        ];
        let spec = AggregateSpec::new()
            .op(Aggregator::Count)
            .op(Aggregator::Sum("age".into()))
            .op(Aggregator::Avg("age".into()));
        let r = aggregate(verts.iter(), &spec).unwrap();
        assert_eq!(r.rows[0].values[0], AggValue::Int(2)); // count = 2
        assert_eq!(r.rows[0].values[1], AggValue::Int(50)); // sum from the one that had it
        assert_eq!(r.rows[0].values[2], AggValue::Float(50.0));
    }

    #[test]
    fn all_numerics_null_when_no_numeric_observations() {
        let verts = vec![
            vertex_with(1, "X", vec![]),
            vertex_with(2, "X", vec![prop("age", PV::StrVal("n/a".into()))]),
        ];
        let spec = AggregateSpec::new()
            .op(Aggregator::Sum("age".into()))
            .op(Aggregator::Min("age".into()))
            .op(Aggregator::Max("age".into()))
            .op(Aggregator::Avg("age".into()));
        let r = aggregate(verts.iter(), &spec).unwrap();
        assert_eq!(r.rows[0].values[0], AggValue::Null);
        assert_eq!(r.rows[0].values[1], AggValue::Null);
        assert_eq!(r.rows[0].values[2], AggValue::Null);
        assert_eq!(r.rows[0].values[3], AggValue::Null);
    }

    #[test]
    fn empty_input_ungrouped_emits_single_row_with_zero_count() {
        let spec = AggregateSpec::new()
            .op(Aggregator::Count)
            .op(Aggregator::Sum("x".into()));
        let r = aggregate(std::iter::empty::<&Vertex>(), &spec).unwrap();
        assert_eq!(r.rows.len(), 1);
        assert_eq!(r.rows[0].values[0], AggValue::Int(0));
        assert_eq!(r.rows[0].values[1], AggValue::Null);
    }

    #[test]
    fn empty_input_grouped_emits_no_rows() {
        let spec = AggregateSpec::new().op(Aggregator::Count).group_by("team");
        let r = aggregate(std::iter::empty::<&Vertex>(), &spec).unwrap();
        assert!(r.rows.is_empty());
    }

    #[test]
    fn group_by_null_bucket_when_property_missing() {
        let verts = vec![
            vertex_with(1, "X", vec![prop("team", PV::StrVal("red".into()))]),
            vertex_with(2, "X", vec![]), // no team -> null bucket
        ];
        let spec = AggregateSpec::new().op(Aggregator::Count).group_by("team");
        let r = aggregate(verts.iter(), &spec).unwrap();
        assert_eq!(r.rows.len(), 2);
        // Null sorts before any populated key in our GroupKey ordering.
        assert_eq!(r.rows[0].key, Some(AggValue::Null));
        assert_eq!(r.rows[0].values, vec![AggValue::Int(1)]);
        assert_eq!(r.rows[1].key, Some(AggValue::Str("red".into())));
        assert_eq!(r.rows[1].values, vec![AggValue::Int(1)]);
    }

    #[test]
    fn group_by_on_non_scalar_errors() {
        let verts = vec![vertex_with(
            1,
            "X",
            vec![prop(
                "tags",
                PV::StrList(rhizome_proto::v1::StringList {
                    items: vec!["a".into()],
                }),
            )],
        )];
        let spec = AggregateSpec::new().op(Aggregator::Count).group_by("tags");
        let err = aggregate(verts.iter(), &spec).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(_)));
    }

    #[test]
    fn streaming_pipeline_matches_one_shot() {
        let verts = vec![
            vertex_with(1, "X", vec![prop("w", PV::IntVal(1))]),
            vertex_with(2, "X", vec![prop("w", PV::IntVal(2))]),
            vertex_with(3, "X", vec![prop("w", PV::IntVal(3))]),
        ];
        let spec = AggregateSpec::new()
            .op(Aggregator::Count)
            .op(Aggregator::Sum("w".into()));

        let one_shot = aggregate(verts.iter(), &spec).unwrap();

        let mut pipe = AggregatePipeline::new(spec);
        for v in &verts {
            pipe.observe(v).unwrap();
        }
        let streamed = pipe.finish();
        assert_eq!(streamed, one_shot);
    }
}
