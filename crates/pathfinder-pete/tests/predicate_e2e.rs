//! Predicate push-down - end-to-end against real
//! `BedrockEngine` + MVCC-aware `Transaction`. Covers:
//!
//! * vertex-side filtering via `TraversalSpec::vertex_predicate`
//!   (string eq, numeric comparison, IN-list, AND/OR/NOT, `IsNull`).
//! * edge-side filtering via `TraversalSpec::edge_predicate`.
//! * conjunction with the existing closure filters.
//! * cursor pagination composes with predicate push-down.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};

use bedrock::{BedrockEngine, LockResolver};
use pathfinder_pete::{
    traverse, traverse_paginated, FieldPath, Op, PageSpec, Predicate, Rhs, TraversalSpec,
};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{property_value::Value as PV, Edge, Property, PropertyValue, Vertex};
use transaxxxtion::TxManager;

static T: AtomicU64 = AtomicU64::new(3_300_000);
fn ticker() -> u64 {
    T.fetch_add(10, Ordering::Relaxed)
}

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
fn pv_bool(b: bool) -> PropertyValue {
    PropertyValue {
        value: Some(PV::BoolVal(b)),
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

fn edge_with_props(from: u64, to: u64, ty: &str, props: Vec<(&str, PropertyValue)>) -> Edge {
    Edge {
        from,
        to,
        edge_type: ty.into(),
        weight: 1.0,
        properties: props
            .into_iter()
            .map(|(n, v)| Property {
                name: n.into(),
                value: Some(v),
            })
            .collect(),
        updated_at: None,
    }
}

/// Seed:
///   1 Person age=30
///   2 Person age=17
///   3 Bot role="scheduler"
///   4 Person age=42 active=true
///   5 Person
/// Edges (from 1):
///   1 -KNOWS-> 2   since=2019
///   1 -KNOWS-> 3   since=2023
///   1 -LIKES-> 4   since=2021
///   1 -KNOWS-> 5   since=2020
fn seed() -> (tempfile::TempDir, BedrockEngine, TxManager) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut tx = mgr.begin();
    tx.put_vertex(vertex(1, "Person", vec![("age", pv_int(30))]))
        .unwrap();
    tx.put_vertex(vertex(2, "Person", vec![("age", pv_int(17))]))
        .unwrap();
    tx.put_vertex(vertex(3, "Bot", vec![("role", pv_str("scheduler"))]))
        .unwrap();
    tx.put_vertex(vertex(
        4,
        "Person",
        vec![("age", pv_int(42)), ("active", pv_bool(true))],
    ))
    .unwrap();
    tx.put_vertex(vertex(5, "Person", vec![])).unwrap();
    mgr.commit(tx).unwrap();

    let mut batch = engine.batch();
    batch
        .put_edge_versioned(
            &edge_with_props(1, 2, "KNOWS", vec![("since", pv_int(2019))]),
            Hlc::new(ticker(), 0),
        )
        .unwrap();
    batch
        .put_edge_versioned(
            &edge_with_props(1, 3, "KNOWS", vec![("since", pv_int(2023))]),
            Hlc::new(ticker(), 0),
        )
        .unwrap();
    batch
        .put_edge_versioned(
            &edge_with_props(1, 4, "LIKES", vec![("since", pv_int(2021))]),
            Hlc::new(ticker(), 0),
        )
        .unwrap();
    batch
        .put_edge_versioned(
            &edge_with_props(1, 5, "KNOWS", vec![("since", pv_int(2020))]),
            Hlc::new(ticker(), 0),
        )
        .unwrap();
    engine.apply(batch).unwrap();

    (dir, engine, mgr)
}

fn ids(vs: &[Vertex]) -> HashSet<u64> {
    vs.iter().map(|v| v.id).collect()
}

#[test]
fn vertex_predicate_filters_by_type() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let spec = TraversalSpec::new(1)
        .max_depth(2)
        .vertex_predicate(Predicate::type_eq("Person"));
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 2, 4, 5].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn vertex_predicate_numeric_range() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // age >= 18 - excludes person 2 (17) and Bot 3 (no age -> no match).
    let adult = Predicate::Leaf {
        field: FieldPath::Property("age".into()),
        op: Op::Ge,
        rhs: Rhs::Value(pv_int(18)),
    };
    let spec = TraversalSpec::new(1).max_depth(2).vertex_predicate(adult);
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 4].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn vertex_predicate_in_list_membership() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let in_ids = Predicate::Leaf {
        field: FieldPath::Property("age".into()),
        op: Op::In,
        rhs: Rhs::List(vec![pv_int(30), pv_int(42)]),
    };
    let spec = TraversalSpec::new(1).max_depth(2).vertex_predicate(in_ids);
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 4].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn vertex_predicate_is_not_null_matches_present_property() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // Predicate rejection cuts the branch (consistent with `vertex_filter`,
    // see traversal.rs module docs). Starting from 1 with `age IS NOT NULL`
    // keeps 1 (age=30), enqueues 2/3/4/5. Of those: 2 (age=17), 4 (age=42)
    // match; 3 (Bot, no age) and 5 (no age) are cut - so traversal deepens
    // only through matching vertices.
    let spec = TraversalSpec::new(1)
        .max_depth(2)
        .vertex_predicate(Predicate::is_not_null("age"));
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 2, 4].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn vertex_predicate_is_null_cuts_branch_at_start() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // Start vertex 1 has `age=30` -> IS NULL fails -> branch cut -> empty.
    // This pins the "predicate rejects start => empty" contract.
    let spec = TraversalSpec::new(1)
        .max_depth(2)
        .vertex_predicate(Predicate::is_null("age"));
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert!(got.is_empty());
    mgr.abort(tx);
}

#[test]
fn vertex_predicate_and_or_not_compose() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // (type == Person AND age > 20) OR type == Bot
    let adult_person = Predicate::and([
        Predicate::type_eq("Person"),
        Predicate::Leaf {
            field: FieldPath::Property("age".into()),
            op: Op::Gt,
            rhs: Rhs::Value(pv_int(20)),
        },
    ]);
    let is_bot = Predicate::type_eq("Bot");
    let pred = Predicate::or([adult_person, is_bot]);
    let spec = TraversalSpec::new(1).max_depth(2).vertex_predicate(pred);
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 3, 4].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn edge_predicate_filters_by_edge_type() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // Only KNOWS edges - LIKES-connected vertex 4 drops out.
    let spec = TraversalSpec::new(1)
        .max_depth(2)
        .edge_predicate(Predicate::type_eq("KNOWS"));
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 2, 3, 5].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn edge_predicate_on_edge_property() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // since >= 2021 - drops edges to 2 (2019) and 5 (2020).
    let recent = Predicate::Leaf {
        field: FieldPath::Property("since".into()),
        op: Op::Ge,
        rhs: Rhs::Value(pv_int(2021)),
    };
    let spec = TraversalSpec::new(1).max_depth(2).edge_predicate(recent);
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 3, 4].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn edge_and_vertex_predicate_compose() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // KNOWS edges AND Person vertices - Bot 3 dropped, LIKES 4 dropped.
    let spec = TraversalSpec::new(1)
        .max_depth(2)
        .edge_predicate(Predicate::type_eq("KNOWS"))
        .vertex_predicate(Predicate::type_eq("Person"));
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    assert_eq!(ids(&got), [1, 2, 5].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn predicate_conjuncts_with_existing_closure_filter() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    // vertex_predicate: type Person;   vertex_filter closure: age < 35
    let spec = TraversalSpec::new(1)
        .max_depth(2)
        .vertex_predicate(Predicate::type_eq("Person"))
        .vertex_filter(|v: &Vertex| {
            v.properties
                .iter()
                .find(|p| p.name == "age")
                .and_then(|p| p.value.as_ref())
                .and_then(|pv| match &pv.value {
                    Some(PV::IntVal(i)) => Some(*i < 35),
                    _ => None,
                })
                .unwrap_or(false)
        });
    let got = traverse(&mut tx, &engine, &LockResolver::local(&engine, 0), 0, &spec).unwrap();
    // Only persons with age < 35: 1 (30), 2 (17).
    assert_eq!(ids(&got), [1, 2].into_iter().collect());
    mgr.abort(tx);
}

#[test]
fn predicate_composes_with_cursor_pagination() {
    let (_d, engine, mgr) = seed();
    let mut tx = mgr.begin();
    let snapshot = tx.start_ts();
    let spec = TraversalSpec::new(1)
        .max_depth(2)
        .vertex_predicate(Predicate::type_eq("Person"));
    let page1 = traverse_paginated(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &spec,
        &PageSpec::new(2),
    )
    .unwrap();
    assert_eq!(page1.items.len(), 2);
    assert!(page1.next_cursor.is_some());
    let c1 = page1.next_cursor.unwrap();
    assert_eq!(c1.snapshot(), snapshot);
    mgr.abort(tx);

    // Reopen at the same snapshot for page 2.
    let mut tx2 = mgr.begin_at(snapshot);
    let page2 = traverse_paginated(
        &mut tx2,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &spec,
        &PageSpec::new(2).with_cursor(c1),
    )
    .unwrap();
    // Full set is {1, 2, 4, 5}; page1 yielded two, page2 yields the rest.
    let seen: HashSet<u64> = page1
        .items
        .iter()
        .chain(page2.items.iter())
        .map(|v| v.id)
        .collect();
    assert_eq!(seen, [1, 2, 4, 5].into_iter().collect());
    assert!(page2.next_cursor.is_none());
    mgr.abort(tx2);
}
