//! Prometheus counters / gauges for the metastore raft group.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Clone, Default)]
pub struct Metrics {
    inner: Arc<MetricsInner>,
}

#[derive(Default)]
struct MetricsInner {
    leader_transitions: AtomicU64,
    proposes_total: AtomicU64,
    propose_latency_ms_sum: AtomicU64,
    propose_latency_ms_count: AtomicU64,
    watchers_active: AtomicU64,
    watch_lag_ms_max: AtomicU64,
    applied_index: AtomicU64,
    /// Successful raft-log compaction passes. Silence
    /// here means the metastore loop has died and the local raft
    /// log is growing unbounded.
    raft_compactions_total: AtomicU64,
    /// Cumulative raft-log entries dropped by compaction.
    raft_log_entries_dropped_total: AtomicU64,
}

impl Metrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc_leader_transitions(&self) {
        self.inner
            .leader_transitions
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn observe_propose_latency(&self, elapsed_ms: u64) {
        self.inner.proposes_total.fetch_add(1, Ordering::Relaxed);
        self.inner
            .propose_latency_ms_sum
            .fetch_add(elapsed_ms, Ordering::Relaxed);
        self.inner
            .propose_latency_ms_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_applied_index(&self, idx: u64) {
        self.inner.applied_index.store(idx, Ordering::Relaxed);
    }

    pub fn inc_watchers(&self) {
        self.inner.watchers_active.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_watchers(&self) {
        self.inner.watchers_active.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn observe_watch_lag(&self, lag_ms: u64) {
        self.inner
            .watch_lag_ms_max
            .fetch_max(lag_ms, Ordering::Relaxed);
    }

    /// Bump compaction-pass counter and add dropped
    /// entries - called once per successful tick of the loop in
    /// `bin/rhizome_metastore.rs`.
    pub fn record_compaction(&self, log_entries_dropped: u64) {
        self.inner
            .raft_compactions_total
            .fetch_add(1, Ordering::Relaxed);
        if log_entries_dropped > 0 {
            self.inner
                .raft_log_entries_dropped_total
                .fetch_add(log_entries_dropped, Ordering::Relaxed);
        }
    }

    #[must_use]
    pub fn raft_compactions_count(&self) -> u64 {
        self.inner.raft_compactions_total.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn raft_log_entries_dropped_count(&self) -> u64 {
        self.inner
            .raft_log_entries_dropped_total
            .load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn leader_transitions_count(&self) -> u64 {
        self.inner.leader_transitions.load(Ordering::Relaxed)
    }

    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn propose_latency_avg_ms(&self) -> f64 {
        let sum = self.inner.propose_latency_ms_sum.load(Ordering::Relaxed) as f64;
        let count = self.inner.propose_latency_ms_count.load(Ordering::Relaxed) as f64;
        if count == 0.0 {
            0.0
        } else {
            sum / count
        }
    }

    #[must_use]
    pub fn applied_index(&self) -> u64 {
        self.inner.applied_index.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn watchers_active(&self) -> u64 {
        self.inner.watchers_active.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn watch_lag_ms_max(&self) -> u64 {
        self.inner.watch_lag_ms_max.load(Ordering::Relaxed)
    }

    /// Render all metastore series in Prometheus text format. Used by
    /// the standalone binary's `/metrics` endpoint and unit tests; the
    /// library doesn't own an HTTP server, so we emit raw text and let
    /// the binary glue it onto its `axum` router.
    #[must_use]
    pub fn render_prometheus(&self) -> String {
        format!(
            "# HELP rhizome_metastore_leader_transitions leader transitions observed\n\
             # TYPE rhizome_metastore_leader_transitions counter\n\
             rhizome_metastore_leader_transitions {}\n\
             # HELP rhizome_metastore_applied_index raft applied index\n\
             # TYPE rhizome_metastore_applied_index gauge\n\
             rhizome_metastore_applied_index {}\n\
             # HELP rhizome_metastore_propose_latency_ms_avg average propose latency in ms\n\
             # TYPE rhizome_metastore_propose_latency_ms_avg gauge\n\
             rhizome_metastore_propose_latency_ms_avg {}\n\
             # HELP rhizome_metastore_watchers_active currently active watch streams\n\
             # TYPE rhizome_metastore_watchers_active gauge\n\
             rhizome_metastore_watchers_active {}\n\
             # HELP rhizome_metastore_watch_lag_ms_max max observed watch delivery lag in ms\n\
             # TYPE rhizome_metastore_watch_lag_ms_max gauge\n\
             rhizome_metastore_watch_lag_ms_max {}\n\
             # HELP rhizome_metastore_raft_compactions raft-log compaction passes\n\
             # TYPE rhizome_metastore_raft_compactions counter\n\
             rhizome_metastore_raft_compactions {}\n\
             # HELP rhizome_metastore_raft_log_entries_dropped cumulative raft-log entries dropped by compaction\n\
             # TYPE rhizome_metastore_raft_log_entries_dropped counter\n\
             rhizome_metastore_raft_log_entries_dropped {}\n",
            self.leader_transitions_count(),
            self.applied_index(),
            self.propose_latency_avg_ms(),
            self.watchers_active(),
            self.watch_lag_ms_max(),
            self.raft_compactions_count(),
            self.raft_log_entries_dropped_count(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_prometheus_emits_all_series() {
        let m = Metrics::new();
        m.inc_leader_transitions();
        m.observe_propose_latency(7);
        m.set_applied_index(42);
        m.inc_watchers();
        m.observe_watch_lag(13);
        m.record_compaction(8);

        let out = m.render_prometheus();
        assert!(
            out.contains("rhizome_metastore_leader_transitions 1"),
            "{out}"
        );
        assert!(out.contains("rhizome_metastore_applied_index 42"), "{out}");
        assert!(
            out.contains("rhizome_metastore_propose_latency_ms_avg 7"),
            "{out}"
        );
        assert!(out.contains("rhizome_metastore_watchers_active 1"), "{out}");
        assert!(
            out.contains("rhizome_metastore_watch_lag_ms_max 13"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_metastore_raft_compactions 1"),
            "{out}"
        );
        assert!(
            out.contains("rhizome_metastore_raft_log_entries_dropped 8"),
            "{out}"
        );
    }

    #[test]
    fn watch_lag_max_is_monotone() {
        let m = Metrics::new();
        m.observe_watch_lag(5);
        m.observe_watch_lag(3);
        m.observe_watch_lag(11);
        m.observe_watch_lag(7);
        assert_eq!(m.watch_lag_ms_max(), 11);
    }

    #[test]
    fn watchers_active_inc_dec() {
        let m = Metrics::new();
        m.inc_watchers();
        m.inc_watchers();
        assert_eq!(m.watchers_active(), 2);
        m.dec_watchers();
        assert_eq!(m.watchers_active(), 1);
    }
}
