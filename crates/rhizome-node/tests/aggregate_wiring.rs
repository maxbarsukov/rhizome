//! Verifies that the proto's
//! `Rhizome.Aggregate` RPC actually drives `pathfinder_pete::aggregate`
//! end-to-end through the production handler - not silently dropped,
//! not bypassed by the existing `Traverse` path - and that `tx` is
//! threaded through `TxRegistry::with_tx + traverse_cancellable` for
//! tx-bound walks.
//!
//! Seven properties:
//!
//! 1. **COUNT/SUM/AVG/MIN/MAX over a non-trivial fan-out.** Build a
//!    "1 <-> 2..N" star graph with a numeric property, ask all five
//!    operators in one RPC, assert the row matches the hand-computed
//!    expectation (catches "operator order shuffled", "Avg coerces to
//!    Int" regressions).
//! 2. **GROUP BY string property partitions rows.** Per-group COUNT
//!    and SUM must mirror what `pathfinder_pete::aggregate` produces;
//!    rows must come back sorted by group key (deterministic output).
//! 3. **Empty aggregators => `InvalidArgument`.** The handler refuses
//!    no-op aggregation up-front rather than blocking the BFS for no
//!    reason.
//! 4. **`SUM` without a property name => `InvalidArgument`.** Catches
//!    "aggregator wired but property never threaded" regression.
//! 5. **Tx-bound aggregate pins reads to `start_ts`**.
//!    Reader's `Aggregate(Sum("age"), tx=h)` returns the pre-write
//!    snapshot; live aggregate sees the writer. Proves the BFS
//!    phase routes through `with_tx + traverse_cancellable`.
//! 6. **Unknown `tx_id` => `NotFound`** (not silently degraded to
//!    live, not stale `Unimplemented`). Regression guard for the
//!    wiring.
//! 7. **`PathError::InvalidQuery` => `InvalidArgument`.** Group-by on
//!    a non-scalar property (e.g. a `StrList`) bubbles up the same
//!    error code that the library produces - no `Internal` 500.

use std::sync::Arc;

use bedrock::BedrockEngine;
use clockwork_ferryman::{
    BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
};
use rhizome_common::time::{MockTrueTime, NtpTrueTime, TrueTime};
use rhizome_node::config::DEFAULT_SOFT_DELETE_TTL_MS;
use rhizome_node::{Metrics, RhizomeServiceState, TxRegistry};
use rhizome_proto::v1::rhizome_server::Rhizome;
use rhizome_proto::v1::{
    agg_value, property_value, AggregateRequest, Aggregator as ProtoAggregator, AggregatorKind,
    CreateEdgeRequest, CreateVertexRequest, Direction, Edge, Hlc as ProtoHlc, Property,
    PropertyValue, StringList, TraverseRequest, TxHandle, Vertex,
};
use tempfile::TempDir;
use tonic::{Code, Request};
use transaxxxtion::{IsolationLevel, TxManager};

const SHARD_GROUP_ID: u32 = 0;

fn vertex(id: u64, ty: &str, props: Vec<Property>) -> Vertex {
    Vertex {
        id,
        vertex_type: ty.into(),
        properties: props,
        embedding: None,
        updated_at: None,
    }
}

fn edge(from: u64, to: u64, ty: &str) -> Edge {
    Edge {
        from,
        to,
        edge_type: ty.into(),
        properties: vec![],
        updated_at: None,
        weight: 0.0,
    }
}

fn int_prop(name: &str, v: i64) -> Property {
    Property {
        name: name.into(),
        value: Some(PropertyValue {
            value: Some(property_value::Value::IntVal(v)),
        }),
    }
}

fn str_prop(name: &str, v: &str) -> Property {
    Property {
        name: name.into(),
        value: Some(PropertyValue {
            value: Some(property_value::Value::StrVal(v.into())),
        }),
    }
}

fn auto_advancing_truetime(seed_ms: u64) -> Arc<dyn TrueTime> {
    let mock = MockTrueTime::new(seed_ms, 0);
    mock.set_auto_advance(1);
    Arc::new(mock)
}

async fn fresh_state() -> (TempDir, RhizomeServiceState) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();

    let storage = BedrockRaftStorage::new(engine.clone(), SHARD_GROUP_ID);
    let sm = BedrockStateMachine::new(engine.clone());
    let cfg = RaftConfig::single_node(1, SHARD_GROUP_ID);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let tx_manager = Arc::new(TxManager::new(engine.clone()));
    let tx_registry = Arc::new(TxRegistry::new(tx_manager));
    let state = RhizomeServiceState::new(
        engine.clone(),
        Arc::new(handle),
        metrics,
        tx_registry,
        IsolationLevel::Snapshot,
        auto_advancing_truetime(1_000),
        3_600_000,
        DEFAULT_SOFT_DELETE_TTL_MS,
        0,
    );
    (dir, state)
}

/// snapshot-pinning helper: real wall-clock `TrueTime` so
/// `Transaction.start_ts` (from `HlcClock::tick()`) and the writer's
/// `WriteCommand.commit_at_ms` (from `truetime.now().midpoint()`)
/// share a scale. Mock seeded at 1k ms would never beat a wall-clock
/// `HlcClock` at 1.778T ms - see `traverse_tx_wiring.rs` for the same
/// rationale.
async fn fresh_state_real_time() -> (TempDir, RhizomeServiceState) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();

    let storage = BedrockRaftStorage::new(engine.clone(), SHARD_GROUP_ID);
    let sm = BedrockStateMachine::new(engine.clone());
    let cfg = RaftConfig::single_node(1, SHARD_GROUP_ID);
    let router = Arc::new(GroupRouter::new());
    let pool = RaftPeerPool::new();
    let handle = RaftNode::spawn(cfg, storage, sm, pool, router)
        .await
        .unwrap();
    handle.campaign().await.unwrap();

    let truetime: Arc<dyn TrueTime> = Arc::new(NtpTrueTime::default());
    let tx_manager = Arc::new(TxManager::with_clock_and_truetime(
        engine.clone(),
        rhizome_common::hlc::HlcClock::new(),
        truetime.clone(),
    ));
    let tx_registry = Arc::new(TxRegistry::new(tx_manager));
    let state = RhizomeServiceState::new(
        engine.clone(),
        Arc::new(handle),
        metrics,
        tx_registry,
        IsolationLevel::Snapshot,
        truetime,
        3_600_000,
        DEFAULT_SOFT_DELETE_TTL_MS,
        0,
    );
    (dir, state)
}

/// Build a star: vertex 1 -> 2,3,4,5,6 over `KNOWS` edges. Each spoke
/// carries an `age` property. Returns the spoke ages in the order they
/// were inserted so tests can compute hand expectations without a hash.
async fn build_star(state: &RhizomeServiceState) -> Vec<i64> {
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person", vec![])),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    let ages = vec![20i64, 30, 40, 50, 60];
    for (i, age) in ages.iter().enumerate() {
        let id = (i as u64) + 2;
        let team = if i % 2 == 0 { "red" } else { "blue" };
        state
            .create_vertex(Request::new(CreateVertexRequest {
                vertex: Some(vertex(
                    id,
                    "Person",
                    vec![int_prop("age", *age), str_prop("team", team)],
                )),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
        state
            .create_edge(Request::new(CreateEdgeRequest {
                edge: Some(edge(1, id, "KNOWS")),
                tx: None,
                idempotency_key: String::new(),
            }))
            .await
            .unwrap();
    }
    ages
}

fn count_op() -> ProtoAggregator {
    ProtoAggregator {
        kind: AggregatorKind::Count as i32,
        property: String::new(),
    }
}

fn op(kind: AggregatorKind, prop: &str) -> ProtoAggregator {
    ProtoAggregator {
        kind: kind as i32,
        property: prop.into(),
    }
}

fn star_traverse(start: u64) -> TraverseRequest {
    TraverseRequest {
        start,
        direction: Direction::Out as i32,
        max_depth: 1,
        edge_types: vec![],
        page_size: 0,
        vertex_predicate: None,
        edge_predicate: None,
        tx: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn count_sum_avg_min_max_over_star_neighbours() {
    let (_d, state) = fresh_state().await;
    let ages = build_star(&state).await;

    let resp = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![
                count_op(),
                op(AggregatorKind::Sum, "age"),
                op(AggregatorKind::Avg, "age"),
                op(AggregatorKind::Min, "age"),
                op(AggregatorKind::Max, "age"),
            ],
            group_by: String::new(),
            tx: None,
        }))
        .await
        .unwrap()
        .into_inner();

    // Star: 5 spokes, no start vertex (production traverse skips it).
    assert_eq!(resp.rows.len(), 1, "{resp:?}");
    let row = &resp.rows[0];
    assert!(row.key.is_none(), "ungrouped row must have no key");
    assert_eq!(row.values.len(), 5);

    let sum: i64 = ages.iter().sum();
    #[allow(clippy::cast_precision_loss)]
    let avg = sum as f64 / ages.len() as f64;
    let min = *ages.iter().min().unwrap();
    let max = *ages.iter().max().unwrap();
    let count = i64::try_from(ages.len()).unwrap();

    assert_eq!(
        row.values[0].value,
        Some(agg_value::Value::IntVal(count)),
        "Count"
    );
    assert_eq!(row.values[1].value, Some(agg_value::Value::IntVal(sum)));
    assert_eq!(row.values[2].value, Some(agg_value::Value::DoubleVal(avg)));
    assert_eq!(row.values[3].value, Some(agg_value::Value::IntVal(min)));
    assert_eq!(row.values[4].value, Some(agg_value::Value::IntVal(max)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_by_string_property_partitions_rows() {
    let (_d, state) = fresh_state().await;
    // Spokes 2,4,6 -> "red"; spokes 3,5 -> "blue". Counts: red=3, blue=2.
    let _ages = build_star(&state).await;

    let resp = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![count_op(), op(AggregatorKind::Sum, "age")],
            group_by: "team".into(),
            tx: None,
        }))
        .await
        .unwrap()
        .into_inner();

    // BTreeMap-sorted: "blue" < "red".
    assert_eq!(resp.rows.len(), 2, "{resp:?}");
    let blue = &resp.rows[0];
    assert_eq!(
        blue.key.as_ref().unwrap().value,
        Some(agg_value::Value::StrVal("blue".into()))
    );
    assert_eq!(blue.values[0].value, Some(agg_value::Value::IntVal(2)));
    // ages 30 + 50 = 80 (spokes 3 and 5).
    assert_eq!(blue.values[1].value, Some(agg_value::Value::IntVal(80)));

    let red = &resp.rows[1];
    assert_eq!(
        red.key.as_ref().unwrap().value,
        Some(agg_value::Value::StrVal("red".into()))
    );
    assert_eq!(red.values[0].value, Some(agg_value::Value::IntVal(3)));
    // ages 20 + 40 + 60 = 120 (spokes 2, 4, 6).
    assert_eq!(red.values[1].value, Some(agg_value::Value::IntVal(120)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_aggregators_is_invalid_argument() {
    let (_d, state) = fresh_state().await;
    let _ = build_star(&state).await;

    let err = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![],
            group_by: String::new(),
            tx: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sum_without_property_is_invalid_argument() {
    let (_d, state) = fresh_state().await;
    let _ = build_star(&state).await;

    let err = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![ProtoAggregator {
                kind: AggregatorKind::Sum as i32,
                property: String::new(),
            }],
            group_by: String::new(),
            tx: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
}

/// tx-bound aggregation runs the BFS through
/// `TxRegistry::with_tx`, so vertex reads are pinned to `start_ts`.
/// Reader opens `BeginTx` after a fresh `build_star`, then a
/// concurrent autocommit writer overwrites vertex 2's `age` from 20
/// to 200. Reader's tx-aware `Aggregate(Sum("age"))` must still
/// return the pre-write sum (20+30+40+50+60=200); a live aggregate
/// returns the post-write sum (200+30+40+50+60=380).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_bound_aggregate_pins_reads_to_start_ts() {
    let (_d, state) = fresh_state_real_time().await;
    let _ages = build_star(&state).await; // ages = [20, 30, 40, 50, 60]

    let begin = state
        .begin_tx(Request::new(rhizome_proto::v1::BeginTxRequest {
            isolation: rhizome_proto::v1::IsolationLevel::Serializable as i32,
        }))
        .await
        .unwrap()
        .into_inner();
    let handle = begin.tx.unwrap();

    // Yield wall-clock time so writer.commit_at_ms > reader.start_ts.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    // Concurrent writer: vertex 2 age 20 -> 200, plus mark "team=red"
    // so it stays in the same group as before (group_by tests don't
    // exercise this case but we keep payload consistent).
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(
                2,
                "Person",
                vec![int_prop("age", 200), str_prop("team", "red")],
            )),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    // Tx-aware Aggregate sees pre-write sum.
    let tx_resp = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![op(AggregatorKind::Sum, "age")],
            group_by: String::new(),
            tx: Some(handle),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        tx_resp.rows[0].values[0].value,
        Some(agg_value::Value::IntVal(200)),
        "tx-bound aggregate must see pre-write snapshot, got {tx_resp:?}"
    );

    // Live Aggregate sees the post-write sum.
    let live_resp = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![op(AggregatorKind::Sum, "age")],
            group_by: String::new(),
            tx: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        live_resp.rows[0].values[0].value,
        Some(agg_value::Value::IntVal(380)),
        "live aggregate must see writer, got {live_resp:?}"
    );
}

/// previously this RPC returned `Code::Unimplemented` when
/// `tx` was set. Now `aggregate_inner` routes through
/// `TxRegistry::with_tx` like `Traverse(tx)`, so an unknown `tx_id`
/// must surface as `NotFound` (not silent live-CF read, not
/// `Unimplemented`). Catches a regression that drops the wiring
/// back to the old behaviour.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_with_unknown_tx_handle_returns_not_found() {
    let (_d, state) = fresh_state().await;
    let _ = build_star(&state).await;

    let err = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![count_op()],
            group_by: String::new(),
            tx: Some(TxHandle {
                tx_id: 99_999,
                start_ts: Some(ProtoHlc {
                    physical: 1,
                    logical: 0,
                }),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_by_non_scalar_surfaces_invalid_argument() {
    let (_d, state) = fresh_state().await;
    // Build a tiny graph: 1 -> 2, where 2 has a `tags: StrList` property.
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(1, "Person", vec![])),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    state
        .create_vertex(Request::new(CreateVertexRequest {
            vertex: Some(vertex(
                2,
                "Person",
                vec![Property {
                    name: "tags".into(),
                    value: Some(PropertyValue {
                        value: Some(property_value::Value::StrList(StringList {
                            items: vec!["a".into()],
                        })),
                    }),
                }],
            )),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();
    state
        .create_edge(Request::new(CreateEdgeRequest {
            edge: Some(edge(1, 2, "KNOWS")),
            tx: None,
            idempotency_key: String::new(),
        }))
        .await
        .unwrap();

    let err = state
        .aggregate(Request::new(AggregateRequest {
            source: Some(star_traverse(1)),
            aggregators: vec![count_op()],
            group_by: "tags".into(),
            tx: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
}
