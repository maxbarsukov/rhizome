//! Predicate push-down.
//!
//! A small, serialisable filter AST evaluated at the shard-level BFS
//! **before** results are emitted to the stream. Gateway's GraphQL
//! resolvers can translate a `where: { ... }` clause into this AST
//! and forward it on `TraverseRequest`, so the filter is applied
//! close to the data rather than after the full walk crosses the
//! network.
//!
//! The AST is deliberately a separate type from the closure-based
//! `vertex_filter` / `edge_filter` hooks in [`crate::traversal`]:
//! closures are ergonomic for in-process tests and internal call
//! sites, while `Predicate` is a wire-shape that survives round-
//! trips through proto.
//!
//! ## Operators
//!
//! * `Eq`, `Ne` - same-type equality (int/float auto-promote).
//! * `Lt`, `Le`, `Gt`, `Ge` - numeric + timestamp + lexicographic
//!   string comparisons.
//! * `IsNull`, `IsNotNull` - existence checks; `Eq` never matches a
//!   missing field (SQL three-valued logic collapsed to two-valued
//!   here - missing means "unknown" means "not matched").
//! * `Contains`, `StartsWith`, `EndsWith` - string ops; `Contains`
//!   also applies to `StringList` membership.
//! * `In` - RHS must be [`Rhs::List`]; LHS is a single value.
//!
//! Unsupported combinations (e.g. `Lt` on a bool) evaluate to false
//! instead of erroring, matching SQL-WHERE semantics.
//!
//! ## Layering with the closure filters
//!
//! `TraversalSpec` carries both `{vertex,edge}_predicate` (Rust AST,
//! serialisable) and `{vertex,edge}_filter` (in-process closure).
//! The predicate runs first; if it passes, the closure runs; the
//! conjunction is the final accept/reject decision.

use rhizome_proto::v1 as proto;
use rhizome_proto::v1::{property_value::Value as PV, Edge, PropertyValue, Vertex};

use crate::error::{PathError, Result};

/// Filter AST. Cloneable so callers can share one predicate across
/// many traversals without re-parsing the proto form.
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    /// Always matches.
    True,
    /// Never matches.
    False,
    /// Leaf constraint on a single field.
    Leaf { field: FieldPath, op: Op, rhs: Rhs },
    /// Logical conjunction - short-circuits on first false.
    And(Vec<Predicate>),
    /// Logical disjunction - short-circuits on first true.
    Or(Vec<Predicate>),
    /// Logical negation.
    Not(Box<Predicate>),
}

/// Which field on an entity the predicate reads.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FieldPath {
    /// `Vertex::vertex_type` / `Edge::edge_type`.
    Type,
    /// Named property in the entity's `properties` list.
    Property(String),
}

/// Comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    /// Field is absent or its oneof unset.
    IsNull,
    /// Field is present and its oneof set.
    IsNotNull,
    /// String substring or `StringList` element.
    Contains,
    /// String prefix.
    StartsWith,
    /// String suffix.
    EndsWith,
    /// LHS value equals one of `Rhs::List`.
    In,
}

/// Right-hand side of a leaf.
#[derive(Debug, Clone, PartialEq)]
pub enum Rhs {
    /// No RHS - used by `IsNull` / `IsNotNull`.
    Unit,
    /// Single literal value.
    Value(PropertyValue),
    /// List of values for `In` / `NotIn` (via `Not(In)`).
    List(Vec<PropertyValue>),
}

impl Predicate {
    /// Evaluate against a vertex.
    #[must_use]
    pub fn eval_vertex(&self, v: &Vertex) -> bool {
        self.eval(&VertexTarget(v))
    }

    /// Evaluate against an edge.
    #[must_use]
    pub fn eval_edge(&self, e: &Edge) -> bool {
        self.eval(&EdgeTarget(e))
    }

    fn eval(&self, obj: &dyn Target) -> bool {
        match self {
            Self::True => true,
            Self::False => false,
            Self::And(ps) => ps.iter().all(|p| p.eval(obj)),
            Self::Or(ps) => ps.iter().any(|p| p.eval(obj)),
            Self::Not(inner) => !inner.eval(obj),
            Self::Leaf { field, op, rhs } => eval_leaf(obj, field, *op, rhs),
        }
    }

    // ---------- builders ----------

    /// Shorthand: `Leaf { Property(path), Eq, Value(value) }`.
    #[must_use]
    pub fn eq(path: impl Into<String>, value: PropertyValue) -> Self {
        Self::Leaf {
            field: FieldPath::Property(path.into()),
            op: Op::Eq,
            rhs: Rhs::Value(value),
        }
    }

    /// Shorthand for `Leaf { Type, Eq, Value(Str(ty)) }`.
    #[must_use]
    pub fn type_eq(ty: impl Into<String>) -> Self {
        Self::Leaf {
            field: FieldPath::Type,
            op: Op::Eq,
            rhs: Rhs::Value(PropertyValue {
                value: Some(PV::StrVal(ty.into())),
            }),
        }
    }

    /// Shorthand for `Leaf { Property(path), IsNull, Unit }`.
    #[must_use]
    pub fn is_null(path: impl Into<String>) -> Self {
        Self::Leaf {
            field: FieldPath::Property(path.into()),
            op: Op::IsNull,
            rhs: Rhs::Unit,
        }
    }

    /// Shorthand for `Leaf { Property(path), IsNotNull, Unit }`.
    #[must_use]
    pub fn is_not_null(path: impl Into<String>) -> Self {
        Self::Leaf {
            field: FieldPath::Property(path.into()),
            op: Op::IsNotNull,
            rhs: Rhs::Unit,
        }
    }

    /// Shorthand for `And`.
    #[must_use]
    pub fn and(preds: impl IntoIterator<Item = Predicate>) -> Self {
        Self::And(preds.into_iter().collect())
    }

    /// Shorthand for `Or`.
    #[must_use]
    pub fn or(preds: impl IntoIterator<Item = Predicate>) -> Self {
        Self::Or(preds.into_iter().collect())
    }

    /// Shorthand for `Not`. Named for symmetry with `and`/`or` - the
    /// collision with [`std::ops::Not::not`] is deliberate.
    #[must_use]
    #[allow(clippy::should_implement_trait)]
    pub fn not(pred: Predicate) -> Self {
        Self::Not(Box::new(pred))
    }

    /// Compile a wire-form predicate into the in-memory AST.
    ///
    /// Unset oneof / missing fields normalise to [`Predicate::True`]
    /// so "no predicate" is a no-op. Unknown / unspecified operators
    /// surface as [`PathError::InvalidQuery`].
    pub fn from_proto(p: &proto::Predicate) -> Result<Self> {
        match p.node.as_ref() {
            None => Ok(Self::True),
            Some(proto::predicate::Node::Always(flag)) => {
                Ok(if *flag { Self::True } else { Self::False })
            }
            Some(proto::predicate::Node::Leaf(leaf)) => leaf_from_proto(leaf),
            Some(proto::predicate::Node::All(all)) => all
                .preds
                .iter()
                .map(Self::from_proto)
                .collect::<Result<Vec<_>>>()
                .map(Self::And),
            Some(proto::predicate::Node::Any(any)) => any
                .preds
                .iter()
                .map(Self::from_proto)
                .collect::<Result<Vec<_>>>()
                .map(Self::Or),
            Some(proto::predicate::Node::Negated(inner)) => {
                Self::from_proto(inner).map(|p| Self::Not(Box::new(p)))
            }
        }
    }
}

fn leaf_from_proto(leaf: &proto::PredicateLeaf) -> Result<Predicate> {
    let field = if leaf.field.is_empty() {
        FieldPath::Type
    } else {
        FieldPath::Property(leaf.field.clone())
    };
    let op = op_from_proto(leaf.op)?;
    let rhs = match &leaf.rhs {
        None => Rhs::Unit,
        Some(proto::predicate_leaf::Rhs::Value(pv)) => Rhs::Value(pv.clone()),
        Some(proto::predicate_leaf::Rhs::List(list)) => Rhs::List(list.values.clone()),
    };
    // Sanity: binary ops need Value; IN needs List; presence ops need Unit.
    // We validate instead of silently coercing so gateway bugs don't
    // turn into quiet mismatches on the shard side.
    match op {
        Op::IsNull | Op::IsNotNull => {
            if !matches!(rhs, Rhs::Unit) {
                return Err(PathError::InvalidQuery(format!(
                    "predicate {op:?} must not carry an rhs"
                )));
            }
        }
        Op::In => {
            if !matches!(rhs, Rhs::List(_)) {
                return Err(PathError::InvalidQuery(
                    "predicate IN requires list rhs".into(),
                ));
            }
        }
        _ => {
            if !matches!(rhs, Rhs::Value(_)) {
                return Err(PathError::InvalidQuery(format!(
                    "predicate {op:?} requires a value rhs"
                )));
            }
        }
    }
    Ok(Predicate::Leaf { field, op, rhs })
}

fn op_from_proto(op: i32) -> Result<Op> {
    match proto::PredicateOp::try_from(op) {
        Ok(proto::PredicateOp::Eq) => Ok(Op::Eq),
        Ok(proto::PredicateOp::Ne) => Ok(Op::Ne),
        Ok(proto::PredicateOp::Lt) => Ok(Op::Lt),
        Ok(proto::PredicateOp::Le) => Ok(Op::Le),
        Ok(proto::PredicateOp::Gt) => Ok(Op::Gt),
        Ok(proto::PredicateOp::Ge) => Ok(Op::Ge),
        Ok(proto::PredicateOp::IsNull) => Ok(Op::IsNull),
        Ok(proto::PredicateOp::IsNotNull) => Ok(Op::IsNotNull),
        Ok(proto::PredicateOp::Contains) => Ok(Op::Contains),
        Ok(proto::PredicateOp::StartsWith) => Ok(Op::StartsWith),
        Ok(proto::PredicateOp::EndsWith) => Ok(Op::EndsWith),
        Ok(proto::PredicateOp::In) => Ok(Op::In),
        Ok(proto::PredicateOp::Unspecified) => {
            Err(PathError::InvalidQuery("predicate op unspecified".into()))
        }
        Err(_) => Err(PathError::InvalidQuery(format!(
            "predicate op code {op} is not a known PredicateOp variant"
        ))),
    }
}

// ---------------------------------------------------------------------
// Target abstraction: vertex vs edge (same shape for evaluator)
// ---------------------------------------------------------------------

trait Target {
    fn type_tag(&self) -> &str;
    fn property(&self, name: &str) -> Option<&PropertyValue>;
}

struct VertexTarget<'a>(&'a Vertex);
impl Target for VertexTarget<'_> {
    fn type_tag(&self) -> &str {
        &self.0.vertex_type
    }
    fn property(&self, name: &str) -> Option<&PropertyValue> {
        property_by_name(&self.0.properties, name)
    }
}

struct EdgeTarget<'a>(&'a Edge);
impl Target for EdgeTarget<'_> {
    fn type_tag(&self) -> &str {
        &self.0.edge_type
    }
    fn property(&self, name: &str) -> Option<&PropertyValue> {
        property_by_name(&self.0.properties, name)
    }
}

fn property_by_name<'a>(
    properties: &'a [rhizome_proto::v1::Property],
    name: &str,
) -> Option<&'a PropertyValue> {
    properties
        .iter()
        .find(|p| p.name == name)
        .and_then(|p| p.value.as_ref())
}

// ---------------------------------------------------------------------
// Leaf evaluator
// ---------------------------------------------------------------------

fn eval_leaf(obj: &dyn Target, field: &FieldPath, op: Op, rhs: &Rhs) -> bool {
    // Presence ops handled first - they don't need a typed LHS.
    match op {
        Op::IsNull => return resolve_field(obj, field).is_none(),
        Op::IsNotNull => return resolve_field(obj, field).is_some(),
        _ => {}
    }

    let Some(lhs) = resolve_field(obj, field) else {
        // Missing LHS: every other op returns false (SQL UNKNOWN).
        return false;
    };

    match op {
        Op::In => match rhs {
            Rhs::List(xs) => xs.iter().any(|candidate| pv_equals(&lhs, candidate)),
            // Malformed AST: IN must have a list RHS. Refuse to match.
            _ => false,
        },
        _ => match rhs {
            Rhs::Value(v) => compare(&lhs, op, v),
            // Ops that need a single RHS value but got something else.
            _ => false,
        },
    }
}

/// Resolve a field to a concrete `PropertyValue`. For `Type`,
/// synthesises a `PropertyValue::StrVal(type_tag)` so downstream
/// comparison code can treat it uniformly.
fn resolve_field(obj: &dyn Target, field: &FieldPath) -> Option<PropertyValue> {
    match field {
        FieldPath::Type => {
            let tag = obj.type_tag();
            if tag.is_empty() {
                None
            } else {
                Some(PropertyValue {
                    value: Some(PV::StrVal(tag.to_owned())),
                })
            }
        }
        FieldPath::Property(name) => obj.property(name).cloned(),
    }
}

fn compare(lhs: &PropertyValue, op: Op, rhs: &PropertyValue) -> bool {
    match op {
        Op::Eq => pv_equals(lhs, rhs),
        Op::Ne => !pv_equals(lhs, rhs),
        Op::Lt | Op::Le | Op::Gt | Op::Ge => pv_order(lhs, rhs).is_some_and(|ord| match op {
            Op::Lt => ord.is_lt(),
            Op::Le => ord.is_le(),
            Op::Gt => ord.is_gt(),
            Op::Ge => ord.is_ge(),
            _ => unreachable!(),
        }),
        Op::Contains => pv_contains(lhs, rhs),
        Op::StartsWith => pv_str_op(lhs, rhs, |haystack, needle| haystack.starts_with(needle)),
        Op::EndsWith => pv_str_op(lhs, rhs, |haystack, needle| haystack.ends_with(needle)),
        Op::IsNull | Op::IsNotNull | Op::In => unreachable!("handled earlier"),
    }
}

/// Equality over `PropertyValue`. Int vs float auto-promote so
/// `Eq Int(3) Double(3.0) == true`. Everything else is strict same-
/// variant equality.
///
/// Float equality is intentionally strict bit-compare - SQL `=` on
/// double columns behaves the same, and approx-equality is a policy
/// decision for callers (e.g. spatial queries with tolerance).
#[allow(clippy::float_cmp)]
fn pv_equals(a: &PropertyValue, b: &PropertyValue) -> bool {
    match (a.value.as_ref(), b.value.as_ref()) {
        (Some(PV::StrVal(x)), Some(PV::StrVal(y))) => x == y,
        (Some(PV::DoubleVal(x)), Some(PV::DoubleVal(y))) => x == y,
        (Some(PV::BoolVal(x)), Some(PV::BoolVal(y))) => x == y,
        // Int <-> Int, Ts <-> Ts, and Int <-> Ts all compare raw integers.
        (Some(PV::IntVal(x) | PV::TimestampMs(x)), Some(PV::IntVal(y) | PV::TimestampMs(y))) => {
            x == y
        }
        #[allow(clippy::cast_precision_loss)]
        (Some(PV::IntVal(x)), Some(PV::DoubleVal(y))) => (*x as f64) == *y,
        #[allow(clippy::cast_precision_loss)]
        (Some(PV::DoubleVal(x)), Some(PV::IntVal(y))) => *x == (*y as f64),
        _ => false,
    }
}

/// Total order over compatible variants, `None` for incomparable ones.
fn pv_order(a: &PropertyValue, b: &PropertyValue) -> Option<std::cmp::Ordering> {
    match (a.value.as_ref(), b.value.as_ref()) {
        (Some(PV::DoubleVal(x)), Some(PV::DoubleVal(y))) => x.partial_cmp(y),
        (Some(PV::StrVal(x)), Some(PV::StrVal(y))) => Some(x.cmp(y)),
        // Int <-> Int, Ts <-> Ts, and Int <-> Ts all compare raw integers.
        (Some(PV::IntVal(x) | PV::TimestampMs(x)), Some(PV::IntVal(y) | PV::TimestampMs(y))) => {
            Some(x.cmp(y))
        }
        #[allow(clippy::cast_precision_loss)]
        (Some(PV::IntVal(x)), Some(PV::DoubleVal(y))) => (*x as f64).partial_cmp(y),
        #[allow(clippy::cast_precision_loss)]
        (Some(PV::DoubleVal(x)), Some(PV::IntVal(y))) => x.partial_cmp(&(*y as f64)),
        _ => None,
    }
}

fn pv_contains(haystack: &PropertyValue, needle: &PropertyValue) -> bool {
    match (haystack.value.as_ref(), needle.value.as_ref()) {
        (Some(PV::StrVal(s)), Some(PV::StrVal(sub))) => s.contains(sub.as_str()),
        (Some(PV::StrList(list)), Some(PV::StrVal(elem))) => list.items.iter().any(|v| v == elem),
        _ => false,
    }
}

fn pv_str_op(
    haystack: &PropertyValue,
    needle: &PropertyValue,
    op: impl Fn(&str, &str) -> bool,
) -> bool {
    match (haystack.value.as_ref(), needle.value.as_ref()) {
        (Some(PV::StrVal(s)), Some(PV::StrVal(p))) => op(s.as_str(), p.as_str()),
        _ => false,
    }
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_proto::v1::{Property, StringList};

    fn pv_str(s: &str) -> PropertyValue {
        PropertyValue {
            value: Some(PV::StrVal(s.into())),
        }
    }
    fn pv_int(i: i64) -> PropertyValue {
        PropertyValue {
            value: Some(PV::IntVal(i)),
        }
    }
    fn pv_double(f: f64) -> PropertyValue {
        PropertyValue {
            value: Some(PV::DoubleVal(f)),
        }
    }
    fn pv_bool(b: bool) -> PropertyValue {
        PropertyValue {
            value: Some(PV::BoolVal(b)),
        }
    }
    fn pv_ts(ms: i64) -> PropertyValue {
        PropertyValue {
            value: Some(PV::TimestampMs(ms)),
        }
    }
    fn pv_strlist(xs: &[&str]) -> PropertyValue {
        PropertyValue {
            value: Some(PV::StrList(StringList {
                items: xs.iter().map(|s| (*s).into()).collect(),
            })),
        }
    }

    fn vertex(id: u64, ty: &str, props: Vec<(&str, PropertyValue)>) -> Vertex {
        Vertex {
            id,
            vertex_type: ty.into(),
            properties: props
                .into_iter()
                .map(|(n, v)| Property {
                    name: n.into(),
                    value: Some(v),
                })
                .collect(),
            embedding: None,
            updated_at: None,
        }
    }

    #[test]
    fn true_and_false_match() {
        let v = vertex(1, "Person", vec![]);
        assert!(Predicate::True.eval_vertex(&v));
        assert!(!Predicate::False.eval_vertex(&v));
    }

    #[test]
    fn type_eq_matches_vertex_type() {
        let v = vertex(1, "Person", vec![]);
        assert!(Predicate::type_eq("Person").eval_vertex(&v));
        assert!(!Predicate::type_eq("Bot").eval_vertex(&v));
    }

    #[test]
    fn eq_on_missing_property_is_false() {
        let v = vertex(1, "Person", vec![]);
        let p = Predicate::eq("age", pv_int(30));
        assert!(!p.eval_vertex(&v));
    }

    #[test]
    fn eq_on_present_property_matches() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        assert!(Predicate::eq("age", pv_int(30)).eval_vertex(&v));
        assert!(!Predicate::eq("age", pv_int(31)).eval_vertex(&v));
    }

    #[test]
    fn numeric_order_int_and_double_auto_promote() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        let gt_25 = Predicate::Leaf {
            field: FieldPath::Property("age".into()),
            op: Op::Gt,
            rhs: Rhs::Value(pv_double(25.0)),
        };
        assert!(gt_25.eval_vertex(&v));
        let lt_20 = Predicate::Leaf {
            field: FieldPath::Property("age".into()),
            op: Op::Lt,
            rhs: Rhs::Value(pv_int(20)),
        };
        assert!(!lt_20.eval_vertex(&v));
    }

    #[test]
    fn mixed_int_double_equality_auto_promotes() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        let eq = Predicate::Leaf {
            field: FieldPath::Property("age".into()),
            op: Op::Eq,
            rhs: Rhs::Value(pv_double(30.0)),
        };
        assert!(eq.eval_vertex(&v));
    }

    #[test]
    fn string_lexicographic_order() {
        let v = vertex(1, "Person", vec![("name", pv_str("charlie"))]);
        let gt_alice = Predicate::Leaf {
            field: FieldPath::Property("name".into()),
            op: Op::Gt,
            rhs: Rhs::Value(pv_str("alice")),
        };
        assert!(gt_alice.eval_vertex(&v));
    }

    #[test]
    fn and_or_not_compose() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        let gt_25 = Predicate::Leaf {
            field: FieldPath::Property("age".into()),
            op: Op::Gt,
            rhs: Rhs::Value(pv_int(25)),
        };
        let is_bot = Predicate::type_eq("Bot");
        let and = Predicate::and([Predicate::type_eq("Person"), gt_25.clone()]);
        let or = Predicate::or([is_bot.clone(), gt_25.clone()]);
        let not_bot = Predicate::not(is_bot);
        assert!(and.eval_vertex(&v));
        assert!(or.eval_vertex(&v));
        assert!(not_bot.eval_vertex(&v));
    }

    #[test]
    fn in_list_matches_one_of_values() {
        let v = vertex(1, "Person", vec![("role", pv_str("admin"))]);
        let in_roles = Predicate::Leaf {
            field: FieldPath::Property("role".into()),
            op: Op::In,
            rhs: Rhs::List(vec![pv_str("admin"), pv_str("dev"), pv_str("guest")]),
        };
        assert!(in_roles.eval_vertex(&v));
        let in_other = Predicate::Leaf {
            field: FieldPath::Property("role".into()),
            op: Op::In,
            rhs: Rhs::List(vec![pv_str("dev"), pv_str("guest")]),
        };
        assert!(!in_other.eval_vertex(&v));
    }

    #[test]
    fn contains_starts_ends_with_strings() {
        let v = vertex(1, "Person", vec![("name", pv_str("hello, world"))]);
        let name = "name";
        let op = |op: Op, rhs: &str| Predicate::Leaf {
            field: FieldPath::Property(name.into()),
            op,
            rhs: Rhs::Value(pv_str(rhs)),
        };
        assert!(op(Op::Contains, "world").eval_vertex(&v));
        assert!(op(Op::StartsWith, "hello").eval_vertex(&v));
        assert!(op(Op::EndsWith, "world").eval_vertex(&v));
        assert!(!op(Op::Contains, "bye").eval_vertex(&v));
    }

    #[test]
    fn contains_on_string_list_checks_membership() {
        let v = vertex(
            1,
            "Doc",
            vec![("tags", pv_strlist(&["rust", "graph", "db"]))],
        );
        let has_graph = Predicate::Leaf {
            field: FieldPath::Property("tags".into()),
            op: Op::Contains,
            rhs: Rhs::Value(pv_str("graph")),
        };
        let has_python = Predicate::Leaf {
            field: FieldPath::Property("tags".into()),
            op: Op::Contains,
            rhs: Rhs::Value(pv_str("python")),
        };
        assert!(has_graph.eval_vertex(&v));
        assert!(!has_python.eval_vertex(&v));
    }

    #[test]
    fn is_null_and_is_not_null() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        assert!(Predicate::is_not_null("age").eval_vertex(&v));
        assert!(!Predicate::is_null("age").eval_vertex(&v));
        assert!(Predicate::is_null("email").eval_vertex(&v));
        assert!(!Predicate::is_not_null("email").eval_vertex(&v));
    }

    #[test]
    fn bool_and_timestamp_equality() {
        let v = vertex(
            1,
            "Event",
            vec![
                ("active", pv_bool(true)),
                ("occurred_at", pv_ts(1_700_000_000_000)),
            ],
        );
        assert!(Predicate::eq("active", pv_bool(true)).eval_vertex(&v));
        assert!(!Predicate::eq("active", pv_bool(false)).eval_vertex(&v));
        assert!(Predicate::eq("occurred_at", pv_ts(1_700_000_000_000)).eval_vertex(&v));
    }

    #[test]
    fn type_mismatch_on_order_returns_false_not_error() {
        let v = vertex(1, "Person", vec![("active", pv_bool(true))]);
        let lt_wrong_type = Predicate::Leaf {
            field: FieldPath::Property("active".into()),
            op: Op::Lt,
            rhs: Rhs::Value(pv_int(5)),
        };
        assert!(!lt_wrong_type.eval_vertex(&v));
    }

    #[test]
    fn eval_edge_uses_edge_type_and_properties() {
        let e = Edge {
            from: 1,
            to: 2,
            edge_type: "KNOWS".into(),
            weight: 0.7,
            properties: vec![Property {
                name: "since".into(),
                value: Some(pv_int(2020)),
            }],
            updated_at: None,
        };
        assert!(Predicate::type_eq("KNOWS").eval_edge(&e));
        let since_recent = Predicate::Leaf {
            field: FieldPath::Property("since".into()),
            op: Op::Ge,
            rhs: Rhs::Value(pv_int(2000)),
        };
        assert!(since_recent.eval_edge(&e));
    }

    #[test]
    fn empty_and_is_trivially_true_empty_or_is_trivially_false() {
        let v = vertex(1, "Person", vec![]);
        assert!(Predicate::And(vec![]).eval_vertex(&v));
        assert!(!Predicate::Or(vec![]).eval_vertex(&v));
    }

    #[test]
    fn nested_not_or_and_short_circuits_correctly() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        // !(age < 25 || type == Bot)  === age >= 25 && type != Bot
        let inner = Predicate::or([
            Predicate::Leaf {
                field: FieldPath::Property("age".into()),
                op: Op::Lt,
                rhs: Rhs::Value(pv_int(25)),
            },
            Predicate::type_eq("Bot"),
        ]);
        let outer = Predicate::not(inner);
        assert!(outer.eval_vertex(&v));
    }

    // -----------------------------------------------------------------
    // from_proto compilation
    // -----------------------------------------------------------------

    fn proto_leaf_value(
        field: &str,
        op: proto::PredicateOp,
        value: PropertyValue,
    ) -> proto::Predicate {
        proto::Predicate {
            node: Some(proto::predicate::Node::Leaf(proto::PredicateLeaf {
                field: field.into(),
                op: op as i32,
                rhs: Some(proto::predicate_leaf::Rhs::Value(value)),
            })),
        }
    }

    fn proto_leaf_unit(field: &str, op: proto::PredicateOp) -> proto::Predicate {
        proto::Predicate {
            node: Some(proto::predicate::Node::Leaf(proto::PredicateLeaf {
                field: field.into(),
                op: op as i32,
                rhs: None,
            })),
        }
    }

    #[test]
    fn from_proto_empty_node_is_true() {
        let p = proto::Predicate { node: None };
        let compiled = Predicate::from_proto(&p).unwrap();
        assert_eq!(compiled, Predicate::True);
    }

    #[test]
    fn from_proto_always_maps_to_bool_literal() {
        let compiled_true = Predicate::from_proto(&proto::Predicate {
            node: Some(proto::predicate::Node::Always(true)),
        })
        .unwrap();
        let compiled_false = Predicate::from_proto(&proto::Predicate {
            node: Some(proto::predicate::Node::Always(false)),
        })
        .unwrap();
        assert_eq!(compiled_true, Predicate::True);
        assert_eq!(compiled_false, Predicate::False);
    }

    #[test]
    fn from_proto_leaf_eq_compiles_and_evaluates() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        let p = proto_leaf_value("age", proto::PredicateOp::Eq, pv_int(30));
        assert!(Predicate::from_proto(&p).unwrap().eval_vertex(&v));
    }

    #[test]
    fn from_proto_type_field_matches_vertex_type() {
        let v = vertex(1, "Person", vec![]);
        // Empty field string -> FieldPath::Type.
        let p = proto_leaf_value("", proto::PredicateOp::Eq, pv_str("Person"));
        assert!(Predicate::from_proto(&p).unwrap().eval_vertex(&v));
    }

    #[test]
    fn from_proto_in_list_membership() {
        let v = vertex(1, "Person", vec![("role", pv_str("admin"))]);
        let p = proto::Predicate {
            node: Some(proto::predicate::Node::Leaf(proto::PredicateLeaf {
                field: "role".into(),
                op: proto::PredicateOp::In as i32,
                rhs: Some(proto::predicate_leaf::Rhs::List(proto::PredicateList {
                    values: vec![pv_str("admin"), pv_str("dev")],
                })),
            })),
        };
        assert!(Predicate::from_proto(&p).unwrap().eval_vertex(&v));
    }

    #[test]
    fn from_proto_and_or_not_nest() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        let gt_25 = proto_leaf_value("age", proto::PredicateOp::Gt, pv_int(25));
        let is_bot = proto_leaf_value("", proto::PredicateOp::Eq, pv_str("Bot"));
        let and = proto::Predicate {
            node: Some(proto::predicate::Node::All(proto::PredicateAnd {
                preds: vec![
                    proto_leaf_value("", proto::PredicateOp::Eq, pv_str("Person")),
                    gt_25.clone(),
                ],
            })),
        };
        let or = proto::Predicate {
            node: Some(proto::predicate::Node::Any(proto::PredicateOr {
                preds: vec![is_bot.clone(), gt_25],
            })),
        };
        let neg = proto::Predicate {
            node: Some(proto::predicate::Node::Negated(Box::new(is_bot))),
        };
        assert!(Predicate::from_proto(&and).unwrap().eval_vertex(&v));
        assert!(Predicate::from_proto(&or).unwrap().eval_vertex(&v));
        assert!(Predicate::from_proto(&neg).unwrap().eval_vertex(&v));
    }

    #[test]
    fn from_proto_is_null_and_is_not_null_compile() {
        let v = vertex(1, "Person", vec![("age", pv_int(30))]);
        let is_null = proto_leaf_unit("email", proto::PredicateOp::IsNull);
        let is_not_null = proto_leaf_unit("age", proto::PredicateOp::IsNotNull);
        assert!(Predicate::from_proto(&is_null).unwrap().eval_vertex(&v));
        assert!(Predicate::from_proto(&is_not_null).unwrap().eval_vertex(&v));
    }

    #[test]
    fn from_proto_unspecified_op_errors() {
        let p = proto_leaf_value("age", proto::PredicateOp::Unspecified, pv_int(30));
        let err = Predicate::from_proto(&p).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("unspecified")));
    }

    #[test]
    fn from_proto_binary_op_rejects_list_rhs() {
        let p = proto::Predicate {
            node: Some(proto::predicate::Node::Leaf(proto::PredicateLeaf {
                field: "age".into(),
                op: proto::PredicateOp::Eq as i32,
                rhs: Some(proto::predicate_leaf::Rhs::List(proto::PredicateList {
                    values: vec![pv_int(1), pv_int(2)],
                })),
            })),
        };
        let err = Predicate::from_proto(&p).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("value")));
    }

    #[test]
    fn from_proto_in_op_rejects_scalar_rhs() {
        let p = proto_leaf_value("age", proto::PredicateOp::In, pv_int(30));
        let err = Predicate::from_proto(&p).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("list")));
    }

    #[test]
    fn from_proto_presence_op_rejects_value_rhs() {
        let p = proto_leaf_value("age", proto::PredicateOp::IsNull, pv_int(30));
        let err = Predicate::from_proto(&p).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("must not")));
    }
}
