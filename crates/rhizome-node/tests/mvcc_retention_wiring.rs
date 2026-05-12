//! Verifies MVCC retention pruning is actually wired
//! through the production loop, not just available as a library
//! function on `BedrockEngine`.
//!
//! Three properties:
//!
//! 1. After writing N versions of one vertex and calling
//!    `prune_mvcc_before` with `min_versions_to_keep = K`, the
//!    `PruneReport` reports `N - K` vertices deleted, and a
//!    second pass with the same retention is a no-op (everything
//!    already pruned). Catches a regression where the loop
//!    misconstructs `MvccRetention` and silently keeps everything.
//! 2. The watermark gate works: a watermark below the oldest
//!    version is a no-op pass, regardless of cadence - the loop
//!    must not churn the CF on a quiet cluster.
//! 3. `min_versions_to_keep` floor protects low-churn entities - a
//!    vertex with one version is never dropped to zero, regardless
//!    of how aggressive the watermark is.
//!
//! These tests exercise `BedrockEngine::prune_mvcc_before` directly
//! because that is exactly what the `main.rs` loop calls per tick.
//! A regression in either the engine method or the loop wiring (e.g.
//! the loop accidentally constructing `MvccRetention::keep_all()`)
//! would surface here as `vertices_deleted = 0` on a setup that
//! should drop entries.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bedrock::{BedrockEngine, MvccRetention};
use rhizome_common::hlc::Hlc;
use rhizome_common::time::{MockTrueTime, TrueTime};
use rhizome_node::config::{
    IdempotencyConfig, LockCleanupConfig, MvccRetentionConfig, NodeConfig, RaftCompactionConfig,
    SoftDeleteConfig, TrueTimeConfig, TrueTimeSource,
};
use rhizome_node::{spawn_mvcc_retention, Metrics};
use rhizome_proto::v1::Vertex;
use std::net::SocketAddr;
use transaxxxtion::IsolationLevel;

fn vertex(id: u64, t: &str) -> Vertex {
    Vertex {
        id,
        vertex_type: t.into(),
        properties: vec![],
        embedding: None,
        updated_at: None,
    }
}

#[test]
fn prune_keeps_only_min_versions_under_aggressive_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();

    // 100 versions of one vertex, HLC physical 1..=100.
    for i in 1u64..=100 {
        let mut batch = engine.batch();
        batch
            .put_vertex_versioned(&vertex(42, "Person"), Hlc::new(i, 0))
            .unwrap();
        engine.apply(batch).unwrap();
    }

    // Watermark beyond the newest version + min_versions_to_keep = 5
    // should leave exactly 5 most-recent rows.
    let retention = MvccRetention {
        watermark: Hlc::new(1_000, 0),
        min_versions_to_keep: 5,
    };
    let first = engine.prune_mvcc_before(retention).unwrap();
    assert_eq!(
        first.vertices_deleted, 95,
        "first prune should drop 95 of 100, got {first:?}"
    );

    // Second pass against the same retention must be a no-op - there
    // are only 5 versions left and they are all younger than the
    // watermark only because of the floor.
    let second = engine.prune_mvcc_before(retention).unwrap();
    assert_eq!(
        second.vertices_deleted, 0,
        "second prune should be a no-op, got {second:?}"
    );
}

#[test]
fn prune_with_low_watermark_is_a_noop() {
    // Quiet-cluster guard: the loop ticks at a fixed cadence, so we
    // pass through `prune_mvcc_before` even when nothing is actually
    // eligible. That call must not delete anything.
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();

    for i in 100u64..=110 {
        let mut batch = engine.batch();
        batch
            .put_vertex_versioned(&vertex(7, "Item"), Hlc::new(i, 0))
            .unwrap();
        engine.apply(batch).unwrap();
    }

    // Watermark before the oldest version -> nothing prunable.
    let report = engine
        .prune_mvcc_before(MvccRetention {
            watermark: Hlc::new(50, 0),
            min_versions_to_keep: 2,
        })
        .unwrap();

    assert_eq!(
        report.vertices_deleted, 0,
        "low watermark should not prune anything: {report:?}"
    );
}

#[test]
fn prune_respects_min_versions_floor_for_low_churn_entities() {
    // Property: an entity that has only one version must keep that
    // version no matter how far the watermark advances. Otherwise a
    // long-quiet vertex that someone wrote five years ago would
    // disappear after the first prune pass.
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();

    // Single ancient version of vertex 1.
    {
        let mut batch = engine.batch();
        batch
            .put_vertex_versioned(&vertex(1, "Singleton"), Hlc::new(10, 0))
            .unwrap();
        engine.apply(batch).unwrap();
    }
    // Plus a chatty vertex 2 with 20 versions, used as a sanity
    // check that pruning still works on the rest of the CF.
    for i in 100u64..=119 {
        let mut batch = engine.batch();
        batch
            .put_vertex_versioned(&vertex(2, "Chatty"), Hlc::new(i, 0))
            .unwrap();
        engine.apply(batch).unwrap();
    }

    let report = engine
        .prune_mvcc_before(MvccRetention {
            watermark: Hlc::new(10_000, 0),
            min_versions_to_keep: 2,
        })
        .unwrap();

    // vertex 1 keeps 1 (capped at its only version), vertex 2 keeps
    // 2 (the floor) -> 18 dropped from vertex 2 + 0 from vertex 1.
    assert_eq!(
        report.vertices_deleted, 18,
        "expected 18 dropped (20 - floor 2 from chatty, 0 from singleton): {report:?}"
    );

    // Re-prune is a no-op now that everything is at floor.
    let again = engine
        .prune_mvcc_before(MvccRetention {
            watermark: Hlc::new(10_000, 0),
            min_versions_to_keep: 2,
        })
        .unwrap();
    assert_eq!(again.vertices_deleted, 0);
}

fn cfg_with_mvcc(prune_interval_secs: u64, max_age_ms: u64, min_keep: u32) -> NodeConfig {
    NodeConfig {
        id: 1,
        data_dir: PathBuf::from("/tmp/rhizome-test"),
        client_addr: "127.0.0.1:7000".parse::<SocketAddr>().unwrap(),
        peer_addr: "127.0.0.1:7001".parse::<SocketAddr>().unwrap(),
        health_addr: "127.0.0.1:7003".parse::<SocketAddr>().unwrap(),
        advertise_client_addr: "127.0.0.1:7000".into(),
        advertise_peer_addr: "127.0.0.1:7001".into(),
        etcd: vec![],
        deadlock_orchestrator: None,
        default_isolation: IsolationLevel::Snapshot,
        truetime: TrueTimeConfig {
            source: TrueTimeSource::Mock,
            epsilon_ms: 0,
            ptp_device: PathBuf::from("/dev/ptp0"),
        },
        raft_compaction: RaftCompactionConfig {
            interval_secs: 0,
            retain_log_entries: 0,
        },
        mvcc_retention: MvccRetentionConfig {
            interval_secs: prune_interval_secs,
            max_age_ms,
            min_versions_to_keep: min_keep,
        },
        idempotency: IdempotencyConfig {
            gc_interval_secs: 0,
            ttl_ms: 60_000,
        },
        soft_delete: SoftDeleteConfig {
            gc_interval_secs: 0,
            ttl_ms: 60_000,
        },
        lock_cleanup: LockCleanupConfig {
            interval_secs: 0,
            reconcile_on_boot: false,
        },
        tls: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loop_actually_runs_and_prunes_when_spawned() {
    // End-to-end: drive the **same `spawn_mvcc_retention` the binary
    // calls**, with a 1-second cadence, and assert (a) the metric
    // increments - proving the loop is alive - and (b) MVCC versions
    // actually get dropped - proving the watermark math survives the
    // round-trip from `truetime.now() - max_age_ms` through HLC.
    //
    // Without this test, a regression that makes the loop misuse the
    // mock TrueTime (e.g. building a watermark in the future
    // accidentally) would leave the unit-level assertions intact but
    // never prune anything in production.

    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    // Mock time pinned at 100_000 ms; max_age_ms = 1000 => watermark
    // = 99_000. Versions at HLC physical 1..=50_000 sit far below
    // the watermark and are eligible for pruning.
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(100_000, 0));
    let metrics = Metrics::new();

    for i in 1u64..=50 {
        let mut batch = engine.batch();
        batch
            .put_vertex_versioned(&vertex(99, "Old"), Hlc::new(i, 0))
            .unwrap();
        engine.apply(batch).unwrap();
    }

    let cfg = cfg_with_mvcc(1, 1_000, 5);
    let shutdown = spawn_mvcc_retention(&cfg, engine.clone(), truetime, metrics.clone())
        .expect("loop must spawn at interval=1");

    // Wait up to 5 s for at least one prune pass.
    let mut passes = 0u64;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let rendered = metrics.render();
        if let Some(line) = rendered
            .lines()
            .find(|l| l.starts_with("rhizome_mvcc_prune_passes_total "))
        {
            passes = line
                .split_whitespace()
                .next_back()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            if passes >= 1 {
                break;
            }
        }
    }
    assert!(passes >= 1, "loop never bumped prune_passes metric");

    let _ = shutdown.send(());
    tokio::time::sleep(Duration::from_millis(100)).await;

    let rendered = metrics.render();
    let pruned_line = rendered
        .lines()
        .find(|l| l.starts_with("rhizome_mvcc_vertex_versions_pruned_total "))
        .unwrap_or("");
    let pruned: u64 = pruned_line
        .split_whitespace()
        .next_back()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    // 50 versions, floor 5 -> at least 45 dropped. The loop may have
    // run more than once (idempotent), but we never exceed the
    // initial 50 - 5 = 45.
    assert_eq!(
        pruned, 45,
        "expected 45 pruned (50 versions - 5 min keep), got {pruned} from:\n{rendered}"
    );
}

#[test]
fn loop_disabled_when_interval_is_zero() {
    // Operators with an external retention story disable the
    // built-in loop by setting `interval_secs = 0`. The factory must
    // return `None`, not silently spawn anything.
    let cfg = cfg_with_mvcc(0, 1_000, 5);
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(100_000, 0));
    let metrics = Metrics::new();

    let shutdown = spawn_mvcc_retention(&cfg, engine, truetime, metrics);
    assert!(shutdown.is_none(), "interval=0 must return None");
}
