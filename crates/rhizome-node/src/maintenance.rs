//! Background maintenance loops the production binary spawns:
//!
//! * **Raft log compaction** - periodically truncates the
//!   on-disk raft log up to `applied_index - retain_log_entries` so
//!   disk usage stays bounded.
//! * **MVCC retention prune** - periodically drops
//!   pre-watermark MVCC versions so vertex/edge history doesn't grow
//!   unbounded.
//!
//! Both loops live here (not in `main.rs`) so integration tests can
//! exercise the actual production wiring instead of re-implementing
//! the cadence + metric plumbing inline. Each spawn returns an
//! optional `oneshot::Sender<()>`: drop-or-send drains the loop.
//! `None` is returned when the loop is disabled by config
//! (`interval_secs == 0`).

use std::sync::Arc;

use bedrock::resolver::{LocalPrimaryProbe, LockResolver};
use bedrock::BedrockEngine;
use clockwork_ferryman::{
    spawn_raft_compaction_loop, CompactionObserver, IdempotencyObserver, RaftNodeHandle,
};
use rhizome_common::hlc::Hlc;
use rhizome_common::time::TrueTime;
use tokio::sync::oneshot;
use tokio::time;
use tracing::{info, warn};
use transaxxxtion::{CleanupReport, LockCleanupWorker};

use crate::config::NodeConfig;
use crate::metrics::{
    idempotency_kind_from_claim, EntityKind, EntityKindLabel, IdempotencyKindLabel,
    LockResolveKind, LockResolveKindLabel, Metrics,
};

/// Build an [`IdempotencyObserver`] that bumps the
/// `rhizome_idempotency_claims_total{kind=...}` family every time the
/// state machine resolves a claim. `main.rs` hands this to
/// `BedrockStateMachine::with_idempotency_observer` at boot.
#[must_use]
pub fn idempotency_metric_observer(metrics: Metrics) -> IdempotencyObserver {
    Arc::new(move |claim| {
        let kind = idempotency_kind_from_claim(claim);
        metrics
            .idempotency_claims_total
            .get_or_create(&IdempotencyKindLabel { kind })
            .inc();
    })
}

/// Spawn the periodic idempotency-CF GC loop. Each
/// pass calls `engine.purge_expired_idempotency(now)` with the
/// current `TrueTime` midpoint as `now`. `None` is returned when the
/// cadence is `0`.
#[must_use]
pub fn spawn_idempotency_gc(
    cfg: &NodeConfig,
    engine: BedrockEngine,
    truetime: Arc<dyn TrueTime>,
    metrics: Metrics,
) -> Option<oneshot::Sender<()>> {
    let interval_secs = cfg.idempotency.gc_interval_secs;
    if interval_secs == 0 {
        info!("idempotency GC loop disabled (gc_interval_secs = 0)");
        return None;
    }
    let (tx, mut rx) = oneshot::channel();
    info!(interval_secs, "spawning idempotency GC loop");
    tokio::spawn(async move {
        let mut tick = time::interval(std::time::Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut rx => {
                    info!("idempotency GC loop draining");
                    return;
                }
                _ = tick.tick() => {
                    let now_ms = truetime.now().midpoint();
                    let now = Hlc::new(now_ms, 0);
                    let purge_engine = engine.clone();
                    let join = tokio::task::spawn_blocking(move || {
                        purge_engine.purge_expired_idempotency(now)
                    })
                    .await;
                    match join {
                        Ok(Ok(removed)) => {
                            metrics.idempotency_gc_passes_total.inc();
                            if removed > 0 {
                                metrics
                                    .idempotency_claims_purged_total
                                    .inc_by(removed as u64);
                            }
                            tracing::debug!(removed, "idempotency GC tick");
                        }
                        Ok(Err(e)) => warn!(%e, "idempotency GC tick failed"),
                        Err(join_err) => warn!(%join_err, "idempotency GC join failed"),
                    }
                }
            }
        }
    });
    Some(tx)
}

/// Spawn the periodic tombstone GC loop. Each tick
/// reads `now = truetime.now().midpoint()`, builds an `Hlc(now, 0)`,
/// and calls `engine.purge_expired_tombstones(now)` off the tokio
/// runtime. Returns `None` when `gc_interval_secs == 0`.
#[must_use]
pub fn spawn_tombstone_gc(
    cfg: &NodeConfig,
    engine: BedrockEngine,
    truetime: Arc<dyn TrueTime>,
    metrics: Metrics,
) -> Option<oneshot::Sender<()>> {
    let interval_secs = cfg.soft_delete.gc_interval_secs;
    if interval_secs == 0 {
        info!("tombstone GC loop disabled (gc_interval_secs = 0)");
        return None;
    }
    let (tx, mut rx) = oneshot::channel();
    info!(interval_secs, "spawning tombstone GC loop");
    tokio::spawn(async move {
        let mut tick = time::interval(std::time::Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut rx => {
                    info!("tombstone GC loop draining");
                    return;
                }
                _ = tick.tick() => {
                    let now_ms = truetime.now().midpoint();
                    let now = Hlc::new(now_ms, 0);
                    let purge_engine = engine.clone();
                    let join = tokio::task::spawn_blocking(move || {
                        let started = std::time::Instant::now();
                        let result = purge_engine.purge_expired_tombstones(now);
                        (started.elapsed(), result)
                    })
                    .await;
                    match join {
                        Ok((elapsed, Ok(targets))) => {
                            metrics.tombstone_gc_passes_total.inc();
                            metrics
                                .tombstone_gc_duration_seconds
                                .observe(elapsed.as_secs_f64());
                            for target in &targets {
                                let kind = match target {
                                    bedrock::soft_delete::TombstoneTarget::Vertex { .. } => {
                                        EntityKind::Vertex
                                    }
                                    bedrock::soft_delete::TombstoneTarget::Edge { .. } => {
                                        EntityKind::Edge
                                    }
                                };
                                metrics
                                    .tombstones_purged_total
                                    .get_or_create(&EntityKindLabel { kind })
                                    .inc();
                            }
                            tracing::debug!(
                                ?elapsed,
                                purged = targets.len(),
                                "tombstone GC tick"
                            );
                        }
                        Ok((elapsed, Err(e))) => {
                            warn!(?elapsed, %e, "tombstone GC tick failed");
                        }
                        Err(join_err) => {
                            warn!(%join_err, "tombstone GC join failed");
                        }
                    }
                }
            }
        }
    });
    Some(tx)
}

/// Thin wrapper over [`spawn_raft_compaction_loop`] from
/// `clockwork-ferryman` that bumps the rhizome-node metric family.
/// Returns `None` when `cfg.raft_compaction.interval_secs == 0`. The
/// same upstream loop is reused by `rhizome-metastore::main.rs` with
/// its own per-binary observer.
#[must_use]
pub fn spawn_raft_compaction(
    cfg: &NodeConfig,
    raft_handle: Arc<RaftNodeHandle>,
    metrics: Metrics,
) -> Option<oneshot::Sender<()>> {
    let observer: CompactionObserver = Arc::new(move |report| {
        metrics.raft_log_compactions_total.inc();
        if report.log_entries_dropped > 0 {
            metrics
                .raft_log_entries_dropped_total
                .inc_by(report.log_entries_dropped);
        }
    });
    spawn_raft_compaction_loop(
        raft_handle,
        cfg.raft_compaction.interval_secs,
        cfg.raft_compaction.retain_log_entries,
        observer,
    )
}

/// bump `locks_resolved_total{kind=...}` for each outcome
/// in a single cleanup pass. Pulled out so both the boot-time
/// reconcile and the periodic loop bump the same families with the
/// same kind labels.
fn record_cleanup_report(metrics: &Metrics, report: &CleanupReport) {
    if report.rolled_forward > 0 {
        metrics
            .locks_resolved_total
            .get_or_create(&LockResolveKindLabel {
                kind: LockResolveKind::Committed,
            })
            .inc_by(report.rolled_forward as u64);
    }
    if report.rolled_back > 0 {
        metrics
            .locks_resolved_total
            .get_or_create(&LockResolveKindLabel {
                kind: LockResolveKind::Aborted,
            })
            .inc_by(report.rolled_back as u64);
    }
    if report.still_pending > 0 {
        metrics
            .locks_resolved_total
            .get_or_create(&LockResolveKindLabel {
                kind: LockResolveKind::Pending,
            })
            .inc_by(report.still_pending as u64);
    }
}

/// spawn the periodic orphan-lock cleanup loop. Each tick
/// constructs a fresh `LockCleanupWorker` (it borrows the engine) and
/// runs `run_once(now_ms)` off the tokio runtime. When
/// `cfg.lock_cleanup.reconcile_on_boot == true`, runs an
/// **ignore-TTL** `reconcile_all` once on the calling task before
/// spawning - clears straggler locks left behind by a previous
/// crashed run even when they're inside their nominal TTL.
///
/// Returns `None` when `interval_secs == 0` (loop disabled). The
/// boot-time reconcile still runs - it's gated on its own flag - so
/// a `(reconcile_on_boot=true, interval_secs=0)` setup is the
/// "one-shot startup sweep" mode useful for tests and CLI tools.
#[must_use]
pub fn spawn_lock_cleanup(
    cfg: &NodeConfig,
    engine: BedrockEngine,
    truetime: Arc<dyn TrueTime>,
    local_shard: u32,
    metrics: Metrics,
) -> Option<oneshot::Sender<()>> {
    if cfg.lock_cleanup.reconcile_on_boot {
        let now_ms = truetime.now().midpoint();
        let probe = LocalPrimaryProbe::new(&engine, local_shard);
        let resolver = LockResolver::new(&engine, probe);
        let worker = LockCleanupWorker::new(&engine, resolver);
        let started = std::time::Instant::now();
        match worker.reconcile_all(now_ms) {
            Ok(report) => {
                let elapsed = started.elapsed();
                metrics.lock_cleanup_passes_total.inc();
                metrics
                    .lock_cleanup_duration_seconds
                    .observe(elapsed.as_secs_f64());
                record_cleanup_report(&metrics, &report);
                info!(
                    ?elapsed,
                    scanned = report.scanned,
                    rolled_forward = report.rolled_forward,
                    rolled_back = report.rolled_back,
                    still_pending = report.still_pending,
                    "boot-time lock reconcile completed"
                );
            }
            Err(e) => warn!(%e, "boot-time lock reconcile failed"),
        }
    }

    let interval_secs = cfg.lock_cleanup.interval_secs;
    if interval_secs == 0 {
        info!("lock cleanup loop disabled (interval_secs = 0)");
        return None;
    }
    let (tx, mut rx) = oneshot::channel();
    info!(interval_secs, local_shard, "spawning lock cleanup loop");
    tokio::spawn(async move {
        let mut tick = time::interval(std::time::Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut rx => {
                    info!("lock cleanup loop draining");
                    return;
                }
                _ = tick.tick() => {
                    let now_ms = truetime.now().midpoint();
                    let cleanup_engine = engine.clone();
                    let join = tokio::task::spawn_blocking(move || {
                        let started = std::time::Instant::now();
                        let probe = LocalPrimaryProbe::new(&cleanup_engine, local_shard);
                        let resolver = LockResolver::new(&cleanup_engine, probe);
                        let worker = LockCleanupWorker::new(&cleanup_engine, resolver);
                        let result = worker.run_once(now_ms);
                        (started.elapsed(), result)
                    })
                    .await;
                    match join {
                        Ok((elapsed, Ok(report))) => {
                            metrics.lock_cleanup_passes_total.inc();
                            metrics
                                .lock_cleanup_duration_seconds
                                .observe(elapsed.as_secs_f64());
                            record_cleanup_report(&metrics, &report);
                            tracing::debug!(
                                ?elapsed,
                                scanned = report.scanned,
                                rolled_forward = report.rolled_forward,
                                rolled_back = report.rolled_back,
                                still_pending = report.still_pending,
                                "lock cleanup tick"
                            );
                        }
                        Ok((elapsed, Err(e))) => {
                            warn!(?elapsed, %e, "lock cleanup tick failed");
                        }
                        Err(join_err) => {
                            warn!(%join_err, "lock cleanup join failed");
                        }
                    }
                }
            }
        }
    });
    Some(tx)
}

/// Spawn the periodic MVCC retention prune loop. Returns
/// `None` when `cfg.mvcc_retention.interval_secs == 0`.
///
/// Each pass:
/// 1. Reads the wall-clock midpoint from `TrueTime` (sub-us PTP /
///    sub-10ms NTP). Using the same oracle that drives commit
///    timestamps keeps the retention watermark on the same time
///    axis as the HLC versions being pruned.
/// 2. Computes `watermark = Hlc { physical: now_ms - max_age_ms }`.
/// 3. Calls [`BedrockEngine::prune_mvcc_before`] off the tokio
///    runtime via `spawn_blocking` - the prune is a full CF scan
///    and would otherwise stall the scheduler.
///
/// The metric `rhizome_mvcc_prune_passes_total` ticks once per
/// successful pass, even when nothing was dropped, so silence flags
/// a dead loop.
#[must_use]
pub fn spawn_mvcc_retention(
    cfg: &NodeConfig,
    engine: BedrockEngine,
    truetime: Arc<dyn TrueTime>,
    metrics: Metrics,
) -> Option<oneshot::Sender<()>> {
    let interval_secs = cfg.mvcc_retention.interval_secs;
    if interval_secs == 0 {
        info!("mvcc retention loop disabled (interval_secs = 0)");
        return None;
    }
    let max_age_ms = cfg.mvcc_retention.max_age_ms;
    let min_versions_to_keep =
        usize::try_from(cfg.mvcc_retention.min_versions_to_keep).unwrap_or(usize::MAX);
    let (tx, mut rx) = oneshot::channel();
    info!(
        interval_secs,
        max_age_ms, min_versions_to_keep, "spawning mvcc retention loop"
    );
    tokio::spawn(async move {
        let mut tick = time::interval(std::time::Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut rx => {
                    info!("mvcc retention loop draining");
                    return;
                }
                _ = tick.tick() => {
                    let now_ms = truetime.now().midpoint();
                    let watermark = Hlc::new(now_ms.saturating_sub(max_age_ms), 0);
                    let retention = bedrock::MvccRetention {
                        watermark,
                        min_versions_to_keep,
                    };
                    let prune_engine = engine.clone();
                    let join = tokio::task::spawn_blocking(move || {
                        let started = std::time::Instant::now();
                        let report = prune_engine.prune_mvcc_before(retention);
                        (started.elapsed(), report)
                    })
                    .await;
                    match join {
                        Ok((elapsed, Ok(report))) => {
                            metrics.mvcc_prune_passes_total.inc();
                            metrics
                                .mvcc_prune_duration_seconds
                                .observe(elapsed.as_secs_f64());
                            if report.vertices_deleted > 0 {
                                metrics
                                    .mvcc_vertex_versions_pruned_total
                                    .inc_by(report.vertices_deleted as u64);
                            }
                            if report.edges_deleted > 0 {
                                metrics
                                    .mvcc_edge_versions_pruned_total
                                    .inc_by(report.edges_deleted as u64);
                            }
                            tracing::debug!(
                                ?elapsed,
                                vertices = report.vertices_deleted,
                                edges = report.edges_deleted,
                                "mvcc retention tick"
                            );
                        }
                        Ok((elapsed, Err(e))) => {
                            warn!(?elapsed, %e, "mvcc retention tick failed");
                        }
                        Err(join_err) => {
                            warn!(%join_err, "mvcc retention join failed");
                        }
                    }
                }
            }
        }
    });
    Some(tx)
}
