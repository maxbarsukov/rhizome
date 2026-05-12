//! end-to-end check that `spawn_lock_cleanup` is wired
//! to `LockCleanupWorker` and that its outcome bumps the
//! `lock_cleanup_passes_total`, `locks_resolved_total{kind}`, and
//! `lock_cleanup_duration_seconds` metric families.
//!
//! Two scenarios:
//!
//! 1. **`reconcile_on_boot = true`, `interval_secs = 0`** -
//!    one-shot startup sweep. Seeds an expired lock + a matching
//!    `CF_WRITE` commit record, spawns the helper, asserts the
//!    lock was rolled forward (committed) and the metric ticked.
//! 2. **`reconcile_on_boot = false`, `interval_secs = 1`** -
//!    periodic loop. Seeds an expired lock with no commit record,
//!    spawns, waits ~1.5 s, asserts the lock was rolled back
//!    (aborted) on the first tick. Drops the shutdown handle to
//!    drain the loop.
//!
//! Both tests bypass raft entirely and write directly through
//! `BedrockEngine::buffer_lock_put` + `engine.apply` - what
//! cares about is *the loop*, not the lock-population
//! mechanism.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bedrock::lock::vertex_lock_key;
use bedrock::write_col::WriteMeta;
use bedrock::{BedrockEngine, LockMeta, LockOp};
use rhizome_common::hlc::Hlc;
use rhizome_common::time::{MockTrueTime, TrueTime};
use rhizome_node::config::{
    IdempotencyConfig, LockCleanupConfig, MvccRetentionConfig, NodeConfig, RaftCompactionConfig,
    SoftDeleteConfig, TrueTimeConfig, TrueTimeSource,
};
use rhizome_node::metrics::{LockResolveKind, LockResolveKindLabel};
use rhizome_node::{spawn_lock_cleanup, Metrics};
use rocksdb::WriteBatch;
use tempfile::TempDir;
use transaxxxtion::IsolationLevel;

const SHARD_GROUP_ID: u32 = 0;

fn cfg_with_lock_cleanup(interval_secs: u64, reconcile_on_boot: bool) -> NodeConfig {
    NodeConfig {
        id: 1,
        data_dir: PathBuf::from("/tmp/lock-cleanup-test"),
        client_addr: "127.0.0.1:0".parse().unwrap(),
        peer_addr: "127.0.0.1:0".parse().unwrap(),
        health_addr: "127.0.0.1:0".parse().unwrap(),
        advertise_client_addr: "127.0.0.1:0".to_string(),
        advertise_peer_addr: "127.0.0.1:0".to_string(),
        etcd: vec![],
        deadlock_orchestrator: None,
        default_isolation: IsolationLevel::Snapshot,
        truetime: TrueTimeConfig {
            source: TrueTimeSource::Mock,
            epsilon_ms: 0,
            ptp_device: PathBuf::from("/dev/null"),
        },
        raft_compaction: RaftCompactionConfig {
            interval_secs: 0,
            retain_log_entries: 1024,
        },
        mvcc_retention: MvccRetentionConfig {
            interval_secs: 0,
            max_age_ms: u64::MAX,
            min_versions_to_keep: 2,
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
            interval_secs,
            reconcile_on_boot,
        },
        tls: None,
    }
}

/// Seed a single expired vertex lock + the matching `CF_WRITE`
/// commit record so `LocalPrimaryProbe` classifies it as
/// `Committed`. Returns the `(lock_key, start_ts, commit_ts)` so the
/// caller can assert against engine state.
fn seed_committed_orphan(engine: &BedrockEngine, vertex_id: u64) -> (Vec<u8>, Hlc, Hlc) {
    let lock_key = vertex_lock_key(vertex_id).to_vec();
    let start_ts = Hlc::new(50, 0);
    let commit_ts = Hlc::new(60, 0);
    let meta = LockMeta {
        primary_shard: SHARD_GROUP_ID,
        primary_key: lock_key.clone(),
        start_ts,
        tx_id: 1,
        ttl_expires_ms: 10, // already expired vs any reasonable now_ms
        op: LockOp::Delete,
    };
    let mut batch = WriteBatch::default();
    engine
        .buffer_lock_put(&mut batch, &lock_key, &meta)
        .unwrap();
    engine
        .buffer_write_put(
            &mut batch,
            &lock_key,
            commit_ts,
            WriteMeta {
                op: bedrock::write_col::WriteOp::Delete,
                start_ts,
            },
        )
        .unwrap();
    engine.inner_db().write(batch).unwrap();
    (lock_key, start_ts, commit_ts)
}

/// Seed an expired vertex lock with **no** companion commit
/// record - the probe will classify it as `Aborted` (rolled back).
fn seed_aborted_orphan(engine: &BedrockEngine, vertex_id: u64) -> Vec<u8> {
    let lock_key = vertex_lock_key(vertex_id).to_vec();
    let meta = LockMeta {
        primary_shard: SHARD_GROUP_ID,
        primary_key: lock_key.clone(),
        start_ts: Hlc::new(50, 0),
        tx_id: 2,
        ttl_expires_ms: 10,
        op: LockOp::Delete,
    };
    let mut batch = WriteBatch::default();
    engine
        .buffer_lock_put(&mut batch, &lock_key, &meta)
        .unwrap();
    engine.inner_db().write(batch).unwrap();
    lock_key
}

/// Seed an expired vertex lock whose `primary_shard` lives **on a
/// different shard** than this node. `LocalPrimaryProbe` cannot
/// observe remote primaries (returns `Pending` conservatively), so
/// the worker leaves the lock in place and tallies it as
/// `still_pending`. Mirrors the cross-shard scenario without needing
/// a real `NetworkPrimaryProbe` + a second node.
fn seed_cross_shard_pending_orphan(engine: &BedrockEngine, vertex_id: u64) -> Vec<u8> {
    let lock_key = vertex_lock_key(vertex_id).to_vec();
    let meta = LockMeta {
        primary_shard: SHARD_GROUP_ID + 1, // remote
        primary_key: lock_key.clone(),
        start_ts: Hlc::new(50, 0),
        tx_id: 3,
        ttl_expires_ms: 10,
        op: LockOp::Delete,
    };
    let mut batch = WriteBatch::default();
    engine
        .buffer_lock_put(&mut batch, &lock_key, &meta)
        .unwrap();
    engine.inner_db().write(batch).unwrap();
    lock_key
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boot_reconcile_resolves_committed_orphan() {
    let dir = TempDir::new().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let (lock_key, _start_ts, _commit_ts) = seed_committed_orphan(&engine, 7);
    assert!(
        engine.has_lock(&lock_key).unwrap(),
        "seed must leave a lock for the worker to find"
    );

    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000_000, 0));
    let metrics = Metrics::new();

    // interval=0 + reconcile_on_boot=true => one-shot startup sweep,
    // no background loop. Returns None (loop disabled).
    let cfg = cfg_with_lock_cleanup(0, true);
    let shutdown = spawn_lock_cleanup(
        &cfg,
        engine.clone(),
        truetime.clone(),
        SHARD_GROUP_ID,
        metrics.clone(),
    );
    assert!(
        shutdown.is_none(),
        "interval_secs=0 must skip the loop and return None"
    );

    // The boot reconcile is synchronous on the calling task, so
    // by the time spawn_lock_cleanup returned the lock should be
    // resolved.
    assert!(
        !engine.has_lock(&lock_key).unwrap(),
        "boot reconcile must remove the orphan lock"
    );
    assert_eq!(metrics.lock_cleanup_passes_total.get(), 1);
    let committed = metrics
        .locks_resolved_total
        .get_or_create(&LockResolveKindLabel {
            kind: LockResolveKind::Committed,
        })
        .get();
    assert_eq!(
        committed, 1,
        "committed orphan must increment the rolled-forward family"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_loop_resolves_aborted_orphan() {
    let dir = TempDir::new().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let lock_key = seed_aborted_orphan(&engine, 9);

    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000_000, 0));
    let metrics = Metrics::new();

    // interval=1s, no boot reconcile - only the periodic loop
    // touches the lock. Wait long enough for at least one tick.
    let cfg = cfg_with_lock_cleanup(1, false);
    let shutdown = spawn_lock_cleanup(
        &cfg,
        engine.clone(),
        truetime.clone(),
        SHARD_GROUP_ID,
        metrics.clone(),
    )
    .expect("interval_secs > 0 must spawn the loop");

    // Boot reconcile disabled, so before the first tick fires the
    // lock is still there and metrics are still zero.
    assert!(engine.has_lock(&lock_key).unwrap());
    assert_eq!(metrics.lock_cleanup_passes_total.get(), 0);

    // Tokio's `time::interval` fires immediately on the first tick
    // by default, but `MissedTickBehavior::Skip` doesn't change
    // the first-tick timing. Sleep ~1.2 s so the tick + the
    // spawn_blocking + write all settle.
    tokio::time::sleep(Duration::from_millis(1_200)).await;

    assert!(
        !engine.has_lock(&lock_key).unwrap(),
        "periodic tick must remove the orphan lock"
    );
    assert!(metrics.lock_cleanup_passes_total.get() >= 1);
    let aborted = metrics
        .locks_resolved_total
        .get_or_create(&LockResolveKindLabel {
            kind: LockResolveKind::Aborted,
        })
        .get();
    assert_eq!(
        aborted, 1,
        "aborted orphan must increment the rolled-back family"
    );

    // Drain the loop so the test exits cleanly.
    let _ = shutdown.send(());
}

/// Boot reconcile encounters an orphan whose primary lives on a
/// **remote** shard. `LocalPrimaryProbe` cannot decide remote tx
/// fate without a network probe, so it returns `Pending`
/// conservatively. The cleanup worker tallies the lock as
/// `still_pending` (does *not* remove it) and bumps the
/// `pending` outcome counter. This test exercises the cross-shard
/// `Pending` scenario in single-shard isolation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boot_reconcile_leaves_cross_shard_pending_orphan_alone() {
    let dir = TempDir::new().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let lock_key = seed_cross_shard_pending_orphan(&engine, 11);
    assert!(engine.has_lock(&lock_key).unwrap());

    let truetime: Arc<dyn TrueTime> = Arc::new(MockTrueTime::new(1_000_000, 0));
    let metrics = Metrics::new();

    // Boot reconcile + no periodic loop - synchronous one-shot pass.
    let cfg = cfg_with_lock_cleanup(0, true);
    let shutdown = spawn_lock_cleanup(
        &cfg,
        engine.clone(),
        truetime.clone(),
        SHARD_GROUP_ID,
        metrics.clone(),
    );
    assert!(shutdown.is_none(), "interval=0 must skip the loop");

    // Lock survives - cross-shard primary is unobservable from here.
    assert!(
        engine.has_lock(&lock_key).unwrap(),
        "cross-shard pending lock must NOT be removed by local probe"
    );
    assert_eq!(metrics.lock_cleanup_passes_total.get(), 1);
    let pending = metrics
        .locks_resolved_total
        .get_or_create(&LockResolveKindLabel {
            kind: LockResolveKind::Pending,
        })
        .get();
    assert_eq!(
        pending, 1,
        "remote-primary lock must increment the pending family"
    );
    // Sanity: aborted/committed counters stayed zero.
    let committed = metrics
        .locks_resolved_total
        .get_or_create(&LockResolveKindLabel {
            kind: LockResolveKind::Committed,
        })
        .get();
    let aborted = metrics
        .locks_resolved_total
        .get_or_create(&LockResolveKindLabel {
            kind: LockResolveKind::Aborted,
        })
        .get();
    assert_eq!(committed, 0);
    assert_eq!(aborted, 0);
}
