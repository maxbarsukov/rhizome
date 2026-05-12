//! Process-level telemetry exposed in Prometheus exposition format.
//!
//! We reach for `prometheus-client` rather than the older `prometheus`
//! crate: it's maintained by the Prometheus project itself, has a
//! smaller, more honest API (clean `Counter` / `Gauge` / `Histogram`
//! types instead of a string-typed kitchen sink), and its encoder
//! produces `OpenMetrics` text that `Grafana` Agent and `prometheus_exporter`
//! can both ingest.
//!
//! The [`Metrics`] struct is cloneable - every gRPC handler that wants
//! to record something holds its own clone. Internally all fields are
//! `Arc`-backed atomics, so clones share the same counters. Registration
//! into the `Registry` happens exactly once in [`Metrics::new`].
//!
//! `/metrics` is mounted on the same axum router that serves `/live`
//! and `/ready` so operators scrape one port. See the `router` module
//! and the wiring in `main.rs`.
//!

use std::sync::{Arc, Mutex};

use axum::{
    http::{header, StatusCode},
    response::IntoResponse,
    routing::get,
    Router,
};
use prometheus_client::{
    encoding::text::encode,
    metrics::{counter::Counter, family::Family, gauge::Gauge, histogram::Histogram},
    registry::Registry,
};

/// Bucket boundaries tuned for typical intra-DC RPC latencies, from
/// sub-millisecond up to two and a half seconds. The target p99 for
/// reads is < 5 ms; buckets at 1, 2, 5, and 10 ms let us see where on
/// that curve we sit without burning an absurd number of series.
const LATENCY_BUCKETS_SECONDS: &[f64] = &[
    0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
];

/// Bucket boundaries for commit-wait. The expected window is
/// `2epsilon` - for the default NTP epsilon=7 ms that's ~14 ms, for a PTP-locked
/// host ~200 us. Buckets straddle both regimes so a single histogram
/// can catch tail anomalies (e.g. an epsilon-misconfiguration that pushes
/// commits into the multi-100-ms range).
const COMMIT_WAIT_BUCKETS_SECONDS: &[f64] = &[
    0.0001, 0.0002, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25,
];

/// Bucket boundaries for the MVCC prune pass. Each pass
/// is a full scan over the MVCC CFs; on a quiet node a few ms is
/// realistic, on a busy one with many entities it can stretch into
/// the high-second range. Buckets cover both ends so the histogram
/// flags a backlog before the next tick fires on top of an unfinished
/// pass.
const MVCC_PRUNE_BUCKETS_SECONDS: &[f64] = &[
    0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 300.0,
];

/// Cloneable bundle of the node's metrics. Every subsystem that wants
/// to record samples holds its own clone; the [`Registry`] stays
/// behind an `Arc<Mutex<_>>` because text encoding takes `&Registry`
/// and we only touch it from the `/metrics` handler.
#[derive(Clone)]
pub struct Metrics {
    registry: Arc<Mutex<Registry>>,
    pub rpc_requests_total: Counter,
    pub rpc_errors_total: Counter,
    pub rpc_duration_seconds: Histogram,
    pub raft_log_size_bytes: Gauge,
    pub mvcc_active_txns: Gauge,
    /// CMH probes this node has initiated (ADR-006 Layer 1 emit).
    pub deadlock_probe_sent: Counter,
    /// CMH probes this node has accepted and processed.
    pub deadlock_probe_received: Counter,
    /// CMH probes dropped by dedup, empty-path, or TTL exhaustion.
    pub deadlock_probe_dropped: Counter,
    /// Cycles detected by this node's `ProbeHandler` (initiator side).
    pub deadlock_probe_cycle_detected: Counter,
    /// commit-wait duration sampled inside the
    /// `TrueTime::wait_until_past` wrapper. Records the wall-clock time
    /// every successful commit blocked before ACK; expected p50 is `2epsilon`
    /// (NTP ~= 14 ms, PTP ~= 200 us). Surfaces epsilon mis-configuration as a
    /// multi-100-ms tail.
    pub commit_wait_duration_seconds: Histogram,
    /// Total successful raft-log compaction passes. A pass that
    /// found nothing to drop still bumps this - the absence of new
    /// ticks is itself a signal that the compaction loop is dead.
    pub raft_log_compactions_total: Counter,
    /// Cumulative log entries dropped by compaction across all passes.
    /// Combined with `raft_log_size_bytes`, gives a quick read on
    /// whether retention is keeping up with write rate.
    pub raft_log_entries_dropped_total: Counter,
    /// Total MVCC prune passes. Silence here means the prune loop has
    /// died and disk usage is silently growing.
    pub mvcc_prune_passes_total: Counter,
    /// Cumulative MVCC vertex versions dropped.
    pub mvcc_vertex_versions_pruned_total: Counter,
    /// Cumulative MVCC edge versions dropped.
    pub mvcc_edge_versions_pruned_total: Counter,
    /// Wall-clock duration of one prune pass. The pass is a full CF
    /// scan, so a tail above the cadence interval indicates the loop
    /// will start backlogging.
    pub mvcc_prune_duration_seconds: Histogram,
    /// Total successful idempotency-CF GC passes. Silence here means
    /// dedupe records accumulate without bound.
    pub idempotency_gc_passes_total: Counter,
    /// Cumulative idempotency claims removed by GC.
    pub idempotency_claims_purged_total: Counter,
    /// Claims observed at apply time, by outcome of
    /// `claim_idempotency`. The `kind` label is `fresh`,
    /// `duplicate` (replay short-circuited), or `expired_reclaim`.
    pub idempotency_claims_total: Family<IdempotencyKindLabel, Counter>,
    /// Total successful tombstone GC passes. Silence on this series
    /// means soft-delete tombstones accumulate.
    pub tombstone_gc_passes_total: Counter,
    /// Cumulative tombstones purged, by entity kind.
    pub tombstones_purged_total: Family<EntityKindLabel, Counter>,
    /// Wall-clock duration of one tombstone GC pass.
    pub tombstone_gc_duration_seconds: Histogram,
    /// total successful lock-cleanup passes. Silence
    /// here means orphan Percolator locks accumulate and start
    /// blocking concurrent readers.
    pub lock_cleanup_passes_total: Counter,
    /// cumulative orphan locks resolved, by outcome.
    /// `kind = committed | aborted | pending` matches
    /// `bedrock::resolver::ResolveReport::{RolledForward, RolledBack, Pending}`.
    pub locks_resolved_total: Family<LockResolveKindLabel, Counter>,
    /// wall-clock duration of one lock-cleanup pass.
    pub lock_cleanup_duration_seconds: Histogram,
    /// cumulative lock-probe outcomes recorded on the
    /// transaction read path, by outcome. `kind = clean | rolled_forward
    /// | rolled_back | pending` matches `LockProbeOutcome::as_label`.
    /// Lets operators distinguish steady-state load (mostly `clean`)
    /// from orphan-lock backpressure (`rolled_forward`/`rolled_back`)
    /// from contention (`pending` => WriteConflict bubbled to client).
    pub lock_probe_outcomes_total: Family<LockProbeOutcomeLabel, Counter>,
}

/// Label set for `idempotency_claims_total`. Single field - Prometheus
/// flattens it to `kind="fresh"` etc.
#[derive(Clone, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelSet)]
pub struct IdempotencyKindLabel {
    pub kind: IdempotencyKind,
}

/// Label set for tombstone-purge metrics. `kind = vertex|edge`
/// matches `bedrock::soft_delete::TombstoneTarget`.
#[derive(Clone, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelSet)]
pub struct EntityKindLabel {
    pub kind: EntityKind,
}

#[derive(
    Clone, Copy, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelValue,
)]
pub enum EntityKind {
    Vertex,
    Edge,
}

/// label set for `locks_resolved_total`. `kind` mirrors
/// the three terminal outcomes of `LockResolver::resolve`.
#[derive(Clone, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelSet)]
pub struct LockResolveKindLabel {
    pub kind: LockResolveKind,
}

#[derive(
    Clone, Copy, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelValue,
)]
pub enum LockResolveKind {
    /// Resolver rolled the orphan forward: primary had committed,
    /// MVCC row + write column written, lock removed.
    Committed,
    /// Resolver rolled the orphan back: primary had aborted (or no
    /// commit record exists past TTL), lock removed without MVCC
    /// state.
    Aborted,
    /// Resolver couldn't classify (e.g. primary on a remote shard
    /// under a local-only probe). Lock left in place; next pass
    /// retries.
    Pending,
}

/// label set for `lock_probe_outcomes_total`. `kind` mirrors
/// the four terminal outcomes of a read-path lock probe inside
/// `Transaction::resolve_lock_if_visible`. See
/// `transaxxxtion::LockProbeOutcome` for the canonical semantics.
#[derive(Clone, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelSet)]
pub struct LockProbeOutcomeLabel {
    pub kind: LockProbeKind,
}

#[derive(
    Clone, Copy, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelValue,
)]
pub enum LockProbeKind {
    /// No lock present, or lock is from a future snapshot (skipped).
    Clean,
    /// Resolver rolled the orphan forward (primary was committed).
    RolledForward,
    /// Resolver rolled the orphan back (primary was aborted / expired).
    RolledBack,
    /// Lock holder still in flight - reader surfaces WriteConflict.
    Pending,
}

impl From<transaxxxtion::LockProbeOutcome> for LockProbeKind {
    fn from(o: transaxxxtion::LockProbeOutcome) -> Self {
        match o {
            transaxxxtion::LockProbeOutcome::Clean => Self::Clean,
            transaxxxtion::LockProbeOutcome::RolledForward => Self::RolledForward,
            transaxxxtion::LockProbeOutcome::RolledBack => Self::RolledBack,
            transaxxxtion::LockProbeOutcome::Pending => Self::Pending,
        }
    }
}

/// Outcome of a `claim_idempotency` call as it happens at apply time.
/// Matches `bedrock::idempotency::ClaimResult` one-for-one but is
/// label-encodable for the prometheus-client family.
#[derive(
    Clone, Copy, Debug, Hash, Eq, PartialEq, prometheus_client::encoding::EncodeLabelValue,
)]
pub enum IdempotencyKind {
    /// First time this key was seen - write proceeded.
    Fresh,
    /// Replay of a still-fresh claim - write was skipped.
    Duplicate,
    /// Prior claim had expired by `now`; treated as fresh.
    ExpiredReclaim,
}

/// Bridge `bedrock::ClaimResult` -> `IdempotencyKind`. Pulled out as
/// a free fn so the SM observer in `main.rs` is a one-liner closure.
#[must_use]
pub fn idempotency_kind_from_claim(c: &clockwork_ferryman::ClaimResult) -> IdempotencyKind {
    match c {
        clockwork_ferryman::ClaimResult::Claimed => IdempotencyKind::Fresh,
        clockwork_ferryman::ClaimResult::AlreadyClaimed(_) => IdempotencyKind::Duplicate,
        clockwork_ferryman::ClaimResult::ExpiredReclaimed(_) => IdempotencyKind::ExpiredReclaim,
    }
}

impl Metrics {
    #[must_use]
    #[allow(clippy::too_many_lines, reason = "flat metric registration")]
    pub fn new() -> Self {
        let mut registry = <Registry>::default();

        let rpc_requests_total = Counter::default();
        let rpc_errors_total = Counter::default();
        let rpc_duration_seconds = Histogram::new(LATENCY_BUCKETS_SECONDS.iter().copied());
        let raft_log_size_bytes = Gauge::default();
        let mvcc_active_txns = Gauge::default();
        let deadlock_probe_sent = Counter::default();
        let deadlock_probe_received = Counter::default();
        let deadlock_probe_dropped = Counter::default();
        let deadlock_probe_cycle_detected = Counter::default();
        let commit_wait_duration_seconds =
            Histogram::new(COMMIT_WAIT_BUCKETS_SECONDS.iter().copied());
        let raft_log_compactions_total = Counter::default();
        let raft_log_entries_dropped_total = Counter::default();
        let mvcc_prune_passes_total = Counter::default();
        let mvcc_vertex_versions_pruned_total = Counter::default();
        let mvcc_edge_versions_pruned_total = Counter::default();
        let mvcc_prune_duration_seconds =
            Histogram::new(MVCC_PRUNE_BUCKETS_SECONDS.iter().copied());
        let idempotency_gc_passes_total = Counter::default();
        let idempotency_claims_purged_total = Counter::default();
        let idempotency_claims_total: Family<IdempotencyKindLabel, Counter> = Family::default();
        let tombstone_gc_passes_total = Counter::default();
        let tombstones_purged_total: Family<EntityKindLabel, Counter> = Family::default();
        let tombstone_gc_duration_seconds =
            Histogram::new(MVCC_PRUNE_BUCKETS_SECONDS.iter().copied());
        let lock_cleanup_passes_total = Counter::default();
        let locks_resolved_total: Family<LockResolveKindLabel, Counter> = Family::default();
        let lock_cleanup_duration_seconds =
            Histogram::new(MVCC_PRUNE_BUCKETS_SECONDS.iter().copied());
        let lock_probe_outcomes_total: Family<LockProbeOutcomeLabel, Counter> = Family::default();

        registry.register(
            "rhizome_rpc_requests",
            "Total rhizome gRPC requests served by this node",
            rpc_requests_total.clone(),
        );
        registry.register(
            "rhizome_rpc_errors",
            "Total rhizome gRPC requests that returned a non-OK status",
            rpc_errors_total.clone(),
        );
        registry.register(
            "rhizome_rpc_duration_seconds",
            "End-to-end duration of rhizome gRPC requests",
            rpc_duration_seconds.clone(),
        );
        registry.register(
            "rhizome_raft_log_size_bytes",
            "Approximate size of the on-disk Raft log",
            raft_log_size_bytes.clone(),
        );
        registry.register(
            "rhizome_mvcc_active_txns",
            "Currently active MVCC transactions",
            mvcc_active_txns.clone(),
        );
        registry.register(
            "rhizome_deadlock_probe_sent",
            "CMH deadlock probes emitted by this node (ADR-006)",
            deadlock_probe_sent.clone(),
        );
        registry.register(
            "rhizome_deadlock_probe_received",
            "CMH deadlock probes received and processed by this node",
            deadlock_probe_received.clone(),
        );
        registry.register(
            "rhizome_deadlock_probe_dropped",
            "CMH deadlock probes dropped (dedup, empty path, TTL exhausted)",
            deadlock_probe_dropped.clone(),
        );
        registry.register(
            "rhizome_deadlock_probe_cycle_detected",
            "Cycles detected on the CMH fast-path initiator",
            deadlock_probe_cycle_detected.clone(),
        );
        registry.register(
            "rhizome_commit_wait_duration_seconds",
            "Wall-clock time spent in TrueTime commit-wait before ACK",
            commit_wait_duration_seconds.clone(),
        );
        registry.register(
            "rhizome_raft_log_compactions",
            "Successful raft-log compaction passes triggered by the background loop",
            raft_log_compactions_total.clone(),
        );
        registry.register(
            "rhizome_raft_log_entries_dropped",
            "Total raft-log entries removed by compaction across all passes",
            raft_log_entries_dropped_total.clone(),
        );
        registry.register(
            "rhizome_mvcc_prune_passes",
            "Successful MVCC prune passes triggered by the background loop",
            mvcc_prune_passes_total.clone(),
        );
        registry.register(
            "rhizome_mvcc_vertex_versions_pruned",
            "Cumulative MVCC vertex versions removed by the prune loop",
            mvcc_vertex_versions_pruned_total.clone(),
        );
        registry.register(
            "rhizome_mvcc_edge_versions_pruned",
            "Cumulative MVCC edge versions removed by the prune loop",
            mvcc_edge_versions_pruned_total.clone(),
        );
        registry.register(
            "rhizome_mvcc_prune_duration_seconds",
            "Wall-clock duration of one MVCC prune pass",
            mvcc_prune_duration_seconds.clone(),
        );
        registry.register(
            "rhizome_idempotency_gc_passes",
            "Successful idempotency-CF GC passes",
            idempotency_gc_passes_total.clone(),
        );
        registry.register(
            "rhizome_idempotency_claims_purged",
            "Cumulative idempotency claims removed by GC",
            idempotency_claims_purged_total.clone(),
        );
        registry.register(
            "rhizome_idempotency_claims",
            "Idempotency claims at apply time, by outcome",
            idempotency_claims_total.clone(),
        );
        registry.register(
            "rhizome_tombstone_gc_passes",
            "Successful tombstone-CF GC passes",
            tombstone_gc_passes_total.clone(),
        );
        registry.register(
            "rhizome_tombstones_purged",
            "Cumulative tombstones removed by GC, by kind",
            tombstones_purged_total.clone(),
        );
        registry.register(
            "rhizome_tombstone_gc_duration_seconds",
            "Wall-clock duration of one tombstone GC pass",
            tombstone_gc_duration_seconds.clone(),
        );
        registry.register(
            "rhizome_lock_cleanup_passes",
            "Successful orphan-lock cleanup passes",
            lock_cleanup_passes_total.clone(),
        );
        registry.register(
            "rhizome_locks_resolved",
            "Cumulative orphan locks resolved by the cleanup loop, by outcome",
            locks_resolved_total.clone(),
        );
        registry.register(
            "rhizome_lock_cleanup_duration_seconds",
            "Wall-clock duration of one lock-cleanup pass",
            lock_cleanup_duration_seconds.clone(),
        );
        registry.register(
            "rhizome_lock_probe_outcomes",
            "Read-path lock-probe outcomes by classification",
            lock_probe_outcomes_total.clone(),
        );

        Self {
            registry: Arc::new(Mutex::new(registry)),
            rpc_requests_total,
            rpc_errors_total,
            rpc_duration_seconds,
            raft_log_size_bytes,
            mvcc_active_txns,
            deadlock_probe_sent,
            deadlock_probe_received,
            deadlock_probe_dropped,
            deadlock_probe_cycle_detected,
            commit_wait_duration_seconds,
            raft_log_compactions_total,
            raft_log_entries_dropped_total,
            mvcc_prune_passes_total,
            mvcc_vertex_versions_pruned_total,
            mvcc_edge_versions_pruned_total,
            mvcc_prune_duration_seconds,
            idempotency_gc_passes_total,
            idempotency_claims_purged_total,
            idempotency_claims_total,
            tombstone_gc_passes_total,
            tombstones_purged_total,
            tombstone_gc_duration_seconds,
            lock_cleanup_passes_total,
            locks_resolved_total,
            lock_cleanup_duration_seconds,
            lock_probe_outcomes_total,
        }
    }

    /// Current observed cycle count. Used by E2E tests to assert
    /// fast-path progress without reaching into RPC responses.
    #[must_use]
    pub fn deadlock_probe_cycle_detected_count(&self) -> u64 {
        self.deadlock_probe_cycle_detected.get()
    }

    /// Render the current registry into the Prometheus text format.
    /// Primarily a test hook - the HTTP handler in [`Self::router`]
    /// uses the same path.
    #[must_use]
    pub fn render(&self) -> String {
        let mut buf = String::new();
        let guard = self
            .registry
            .lock()
            .expect("metrics registry mutex poisoned");
        encode(&mut buf, &guard).expect("prometheus text encode is infallible for this registry");
        buf
    }

    /// Build a standalone [`Router`] exposing `/metrics`. The main
    /// wiring `.merge`s this into the health router so one port
    /// answers liveness, readiness, and metrics.
    pub fn router(&self) -> Router {
        let shared = self.registry.clone();
        Router::new().route(
            "/metrics",
            get(move || {
                let shared = shared.clone();
                async move { render_response(&shared) }
            }),
        )
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// adapter - bridges `transaxxxtion::LockProbeOutcomeSink` to
/// the `Metrics::lock_probe_outcomes_total` counter family. Cheap to
/// clone (`Arc<Metrics>` underneath), so every `Transaction` handed out
/// by `TxManager` can hold a sink reference without contention.
#[derive(Clone)]
pub struct LockProbeOutcomeAdapter {
    metrics: Metrics,
}

impl LockProbeOutcomeAdapter {
    #[must_use]
    pub fn new(metrics: Metrics) -> Self {
        Self { metrics }
    }
}

impl transaxxxtion::LockProbeOutcomeSink for LockProbeOutcomeAdapter {
    fn record(&self, outcome: transaxxxtion::LockProbeOutcome) {
        let label = LockProbeOutcomeLabel {
            kind: outcome.into(),
        };
        self.metrics
            .lock_probe_outcomes_total
            .get_or_create(&label)
            .inc();
    }
}

impl std::fmt::Debug for LockProbeOutcomeAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LockProbeOutcomeAdapter").finish()
    }
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Don't try to serialize the whole registry - just mark it as
        // present so structured logs stay readable.
        f.debug_struct("Metrics").field("registry", &"...").finish()
    }
}

fn render_response(registry: &Arc<Mutex<Registry>>) -> impl IntoResponse {
    let mut buf = String::new();
    let guard = match registry.lock() {
        Ok(g) => g,
        Err(poisoned) => {
            // A poisoned lock means a handler panicked mid-render; the
            // registry data is still valid, so pull it out and keep
            // serving scrapes.
            poisoned.into_inner()
        }
    };
    if let Err(e) = encode(&mut buf, &guard) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("metrics encode failed: {e}"),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        buf,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[test]
    fn render_emits_all_registered_series() {
        let metrics = Metrics::new();
        metrics.rpc_requests_total.inc();
        metrics.rpc_errors_total.inc_by(2);
        metrics.rpc_duration_seconds.observe(0.003);
        metrics.raft_log_size_bytes.set(1_024 * 1_024);
        metrics.mvcc_active_txns.set(7);
        metrics.deadlock_probe_sent.inc_by(3);
        metrics.deadlock_probe_received.inc_by(5);
        metrics.deadlock_probe_dropped.inc_by(2);
        metrics.deadlock_probe_cycle_detected.inc();
        metrics.commit_wait_duration_seconds.observe(0.014);
        metrics.raft_log_compactions_total.inc();
        metrics.raft_log_entries_dropped_total.inc_by(42);
        metrics.mvcc_prune_passes_total.inc();
        metrics.mvcc_vertex_versions_pruned_total.inc_by(15);
        metrics.mvcc_edge_versions_pruned_total.inc_by(7);
        metrics.mvcc_prune_duration_seconds.observe(0.012);

        let out = metrics.render();
        assert!(out.contains("# TYPE rhizome_rpc_requests counter"), "{out}");
        assert!(out.contains("rhizome_rpc_requests_total 1"), "{out}");
        assert!(out.contains("rhizome_rpc_errors_total 2"), "{out}");
        assert!(
            out.contains("rhizome_rpc_duration_seconds_count 1"),
            "{out}"
        );
        assert!(out.contains("rhizome_raft_log_size_bytes 1048576"), "{out}");
        assert!(out.contains("rhizome_mvcc_active_txns 7"), "{out}");
        assert!(out.contains("rhizome_deadlock_probe_sent_total 3"), "{out}");
        assert!(
            out.contains("rhizome_deadlock_probe_received_total 5"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_deadlock_probe_dropped_total 2"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_deadlock_probe_cycle_detected_total 1"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_commit_wait_duration_seconds_count 1"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_raft_log_compactions_total 1"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_raft_log_entries_dropped_total 42"),
            "{out}"
        );
        assert!(out.contains("rhizome_mvcc_prune_passes_total 1"), "{out}");
        assert!(
            out.contains("rhizome_mvcc_vertex_versions_pruned_total 15"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_mvcc_edge_versions_pruned_total 7"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_mvcc_prune_duration_seconds_count 1"),
            "{out}"
        );
    }

    #[test]
    fn clones_share_counters() {
        let a = Metrics::new();
        let b = a.clone();
        a.rpc_requests_total.inc();
        b.rpc_requests_total.inc();
        assert!(a.render().contains("rhizome_rpc_requests_total 2"));
    }

    #[tokio::test]
    async fn metrics_endpoint_serves_openmetrics() {
        let metrics = Metrics::new();
        metrics.rpc_requests_total.inc();
        let app = metrics.router();
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(
            ct.starts_with("application/openmetrics-text"),
            "unexpected content-type: {ct}"
        );
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let text = std::str::from_utf8(&body).unwrap();
        assert!(text.contains("rhizome_rpc_requests_total 1"), "{text}");
    }
}
