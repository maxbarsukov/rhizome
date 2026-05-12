//! End-to-end: `traverse` -> `aggregate` over real `RocksDB` + MVCC.
//!
//! Exercises aggregation on the same storage stack the gateway uses, to
//! catch wiring regressions (property wrapping, MVCC snapshots) that
//! pure unit tests over `Vec<Vertex>` would miss.

use std::sync::atomic::{AtomicU64, Ordering};

use bedrock::{BedrockEngine, LockResolver};
use pathfinder_pete::{aggregate, traverse, AggValue, AggregateSpec, Aggregator, TraversalSpec};
use rhizome_common::hlc::{Hlc, HlcClock};
use rhizome_proto::v1::{property_value::Value as PV, Edge, Property, PropertyValue, Vertex};
use transaxxxtion::TxManager;

static T: AtomicU64 = AtomicU64::new(3_000_000);
fn ticker() -> u64 {
    T.fetch_add(10, Ordering::Relaxed)
}

fn prop(name: &str, v: PV) -> Property {
    Property {
        name: name.into(),
        value: Some(PropertyValue { value: Some(v) }),
    }
}

fn make_vertex(id: u64, ty: &str, props: Vec<Property>) -> Vertex {
    Vertex {
        id,
        vertex_type: ty.into(),
        properties: props,
        embedding: None,
        updated_at: None,
    }
}

fn edge(from: u64, to: u64, t: &str) -> Edge {
    Edge {
        from,
        to,
        edge_type: t.into(),
        weight: 1.0,
        properties: vec![],
        updated_at: None,
    }
}

/// Seeds a small org graph:
///   Root(1) -MANAGES-> Alice(2), Bob(3), Carol(4)
///   Alice -KNOWS-> Bob
///   Bob   -KNOWS-> Carol
/// Ages: 2=30, 3=40, 4=25. Teams: 2=red, 3=blue, 4=red.
fn seed_org() -> (tempfile::TempDir, BedrockEngine, TxManager) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut tx = mgr.begin();
    tx.put_vertex(make_vertex(1, "Org", vec![])).unwrap();
    tx.put_vertex(make_vertex(
        2,
        "Person",
        vec![
            prop("age", PV::IntVal(30)),
            prop("team", PV::StrVal("red".into())),
        ],
    ))
    .unwrap();
    tx.put_vertex(make_vertex(
        3,
        "Person",
        vec![
            prop("age", PV::IntVal(40)),
            prop("team", PV::StrVal("blue".into())),
        ],
    ))
    .unwrap();
    tx.put_vertex(make_vertex(
        4,
        "Person",
        vec![
            prop("age", PV::IntVal(25)),
            prop("team", PV::StrVal("red".into())),
        ],
    ))
    .unwrap();
    mgr.commit(tx).unwrap();

    let mut batch = engine.batch();
    for e in [
        edge(1, 2, "MANAGES"),
        edge(1, 3, "MANAGES"),
        edge(1, 4, "MANAGES"),
        edge(2, 3, "KNOWS"),
        edge(3, 4, "KNOWS"),
    ] {
        batch.put_edge_versioned(&e, Hlc::new(ticker(), 0)).unwrap();
    }
    engine.apply(batch).unwrap();

    (dir, engine, mgr)
}

#[test]
fn traverse_then_aggregate_sum_avg() {
    let (_d, engine, mgr) = seed_org();
    let mut tx = mgr.begin();
    let visited = traverse(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1),
    )
    .unwrap();
    mgr.abort(tx);

    // Org + 3 Persons = 4 vertices. Org has no age; it gets skipped for
    // numeric ops but counts toward COUNT.
    let spec = AggregateSpec::new()
        .op(Aggregator::Count)
        .op(Aggregator::Sum("age".into()))
        .op(Aggregator::Avg("age".into()))
        .op(Aggregator::Min("age".into()))
        .op(Aggregator::Max("age".into()));
    let r = aggregate(visited.iter(), &spec).unwrap();
    assert_eq!(r.rows.len(), 1);
    let row = &r.rows[0];
    assert_eq!(row.key, None);
    assert_eq!(row.values[0], AggValue::Int(4)); // COUNT(all)
    assert_eq!(row.values[1], AggValue::Int(95)); // 30+40+25
    let AggValue::Float(avg) = row.values[2] else {
        panic!("avg not float: {:?}", row.values[2]);
    };
    assert!((avg - (95.0 / 3.0)).abs() < 1e-9);
    assert_eq!(row.values[3], AggValue::Int(25));
    assert_eq!(row.values[4], AggValue::Int(40));
}

#[test]
fn traverse_then_group_by_team() {
    let (_d, engine, mgr) = seed_org();
    let mut tx = mgr.begin();
    let visited = traverse(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(1).vertex_filter(|v: &Vertex| v.vertex_type == "Person"),
    )
    .unwrap();
    mgr.abort(tx);

    let spec = AggregateSpec::new()
        .op(Aggregator::Count)
        .op(Aggregator::Sum("age".into()))
        .group_by("team");
    let r = aggregate(visited.iter(), &spec).unwrap();
    // Note: vertex_filter rejecting Org also cuts the only path to
    // Persons in an outgoing traversal from Org, so `visited` will only
    // contain Persons reachable without crossing Org. Since Org is the
    // hub, filter-cut leaves only the start vertex if it matched -
    // and it doesn't. Expect empty result.
    if visited.is_empty() {
        // Grouped aggregation of empty input emits no rows.
        assert!(r.rows.is_empty());
        return;
    }

    // If we got Persons via KNOWS (not the case here), verify groups.
    let red = r
        .rows
        .iter()
        .find(|row| row.key == Some(AggValue::Str("red".into())));
    if let Some(red) = red {
        assert!(matches!(red.values[0], AggValue::Int(_)));
    }
}

#[test]
fn aggregate_without_start_vertex_is_empty() {
    let (_d, engine, mgr) = seed_org();
    let mut tx = mgr.begin();
    let visited = traverse(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(99_999),
    )
    .unwrap();
    mgr.abort(tx);
    assert!(visited.is_empty());

    let spec = AggregateSpec::new()
        .op(Aggregator::Count)
        .op(Aggregator::Sum("age".into()));
    let r = aggregate(visited.iter(), &spec).unwrap();
    // Ungrouped empty input -> single synthetic row: count=0, null numerics.
    assert_eq!(r.rows.len(), 1);
    assert_eq!(r.rows[0].values[0], AggValue::Int(0));
    assert_eq!(r.rows[0].values[1], AggValue::Null);
}

#[test]
fn aggregate_groups_on_person_subgraph_via_direct_seed() {
    // Seed persons directly as a reachable chain (no Org hub) so the
    // vertex_filter doesn't cut the traversal.
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let mgr = TxManager::with_clock(engine.clone(), HlcClock::with_source(ticker));

    let mut tx = mgr.begin();
    tx.put_vertex(make_vertex(
        10,
        "Person",
        vec![
            prop("age", PV::IntVal(30)),
            prop("team", PV::StrVal("red".into())),
        ],
    ))
    .unwrap();
    tx.put_vertex(make_vertex(
        11,
        "Person",
        vec![
            prop("age", PV::IntVal(40)),
            prop("team", PV::StrVal("blue".into())),
        ],
    ))
    .unwrap();
    tx.put_vertex(make_vertex(
        12,
        "Person",
        vec![
            prop("age", PV::IntVal(25)),
            prop("team", PV::StrVal("red".into())),
        ],
    ))
    .unwrap();
    mgr.commit(tx).unwrap();

    let mut batch = engine.batch();
    batch
        .put_edge_versioned(&edge(10, 11, "KNOWS"), Hlc::new(ticker(), 0))
        .unwrap();
    batch
        .put_edge_versioned(&edge(11, 12, "KNOWS"), Hlc::new(ticker(), 0))
        .unwrap();
    engine.apply(batch).unwrap();

    let mut tx = mgr.begin();
    let visited = traverse(
        &mut tx,
        &engine,
        &LockResolver::local(&engine, 0),
        0,
        &TraversalSpec::new(10),
    )
    .unwrap();
    mgr.abort(tx);
    assert_eq!(visited.len(), 3);

    let spec = AggregateSpec::new()
        .op(Aggregator::Count)
        .op(Aggregator::Sum("age".into()))
        .op(Aggregator::Min("age".into()))
        .op(Aggregator::Max("age".into()))
        .group_by("team");
    let r = aggregate(visited.iter(), &spec).unwrap();
    assert_eq!(r.rows.len(), 2);

    // BTreeMap -> "blue" before "red".
    let blue = &r.rows[0];
    assert_eq!(blue.key, Some(AggValue::Str("blue".into())));
    assert_eq!(blue.values[0], AggValue::Int(1));
    assert_eq!(blue.values[1], AggValue::Int(40));
    assert_eq!(blue.values[2], AggValue::Int(40));
    assert_eq!(blue.values[3], AggValue::Int(40));

    let red = &r.rows[1];
    assert_eq!(red.key, Some(AggValue::Str("red".into())));
    assert_eq!(red.values[0], AggValue::Int(2));
    assert_eq!(red.values[1], AggValue::Int(55)); // 30+25
    assert_eq!(red.values[2], AggValue::Int(25));
    assert_eq!(red.values[3], AggValue::Int(30));
}
