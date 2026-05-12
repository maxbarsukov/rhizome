//! Production wiring for the [`TrueTime`] oracle.
//!
//! Bridges [`config::TrueTimeConfig`](crate::config::TrueTimeConfig) into
//! a runtime `Arc<dyn TrueTime>` that the node hands to
//! `TxManager::with_clock_and_truetime`. The factory wraps every concrete
//! oracle in `InstrumentedTrueTime` so the wall-clock window the
//! commit-wait actually spent blocking lands in the
//! `rhizome_commit_wait_duration_seconds` histogram.
//!
//! See ADR-002 for the design.

use std::sync::Arc;
use std::time::Instant;

use rhizome_common::time::{MockTrueTime, NtpTrueTime, TimeInterval, TrueTime};
use tracing::warn;

use crate::config::{TrueTimeConfig, TrueTimeSource};
use crate::error::{NodeError, Result};
use crate::metrics::Metrics;

/// Build the production [`TrueTime`] oracle from the resolved config.
///
/// The returned oracle is always the metric-recording wrapper around a
/// concrete source - so `commit_wait_duration_seconds` updates whether
/// the operator picked NTP, PTP, or (for tests) the mock.
///
/// # Errors
///
/// Returns [`NodeError::InvalidConfig`] when `source = ptp` but the
/// configured device cannot be opened. NTP and Mock are infallible to
/// build.
pub fn build_truetime(cfg: &TrueTimeConfig, metrics: &Metrics) -> Result<Arc<dyn TrueTime>> {
    let inner: Arc<dyn TrueTime> = match cfg.source {
        TrueTimeSource::Ntp => Arc::new(NtpTrueTime::new(cfg.epsilon_ms)),
        TrueTimeSource::Ptp => build_ptp(cfg)?,
        TrueTimeSource::Mock => {
            // The mock is intentionally available in production config:
            // E2E tests need a hermetic epsilon without reaching for an
            // unstable `cfg` flag, and embedded deployments may want to
            // inject their own clock at startup. Warn loudly so an
            // accidental production rollout shows up in logs.
            warn!(
                epsilon_ms = cfg.epsilon_ms,
                "TrueTime source is `mock` - external consistency is not enforced. \
                 Switch to `ntp` or `ptp` for real deployments."
            );
            // Seed at the current wall-clock so begin/commit timestamps
            // remain interpretable in mixed-source clusters.
            let pt_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0));
            Arc::new(MockTrueTime::new(pt_ms, cfg.epsilon_ms))
        }
    };
    Ok(Arc::new(InstrumentedTrueTime {
        inner,
        metrics: metrics.clone(),
    }))
}

#[cfg(target_os = "linux")]
fn build_ptp(cfg: &TrueTimeConfig) -> Result<Arc<dyn TrueTime>> {
    use rhizome_common::time::PtpTrueTime;
    let oracle = PtpTrueTime::open(&cfg.ptp_device, cfg.epsilon_ms).map_err(|e| {
        NodeError::InvalidConfig(format!(
            "failed to open PTP device {}: {e}",
            cfg.ptp_device.display(),
        ))
    })?;
    Ok(Arc::new(oracle))
}

#[cfg(not(target_os = "linux"))]
fn build_ptp(_cfg: &TrueTimeConfig) -> Result<Arc<dyn TrueTime>> {
    Err(NodeError::InvalidConfig(
        "PTP TrueTime source requires Linux (no /dev/ptpN on this platform)".into(),
    ))
}

/// Decorator that records every `wait_until_past` duration into the
/// `rhizome_commit_wait_duration_seconds` histogram. `now()` passes
/// through unchanged - sampling that on every read would dominate the
/// histogram with sub-us noise.
#[derive(Debug)]
struct InstrumentedTrueTime {
    inner: Arc<dyn TrueTime>,
    metrics: Metrics,
}

impl TrueTime for InstrumentedTrueTime {
    fn now(&self) -> TimeInterval {
        self.inner.now()
    }

    fn wait_until_past(&self, deadline_ms: u64) {
        let started = Instant::now();
        self.inner.wait_until_past(deadline_ms);
        self.metrics
            .commit_wait_duration_seconds
            .observe(started.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn ntp_cfg(eps: u64) -> TrueTimeConfig {
        TrueTimeConfig {
            source: TrueTimeSource::Ntp,
            epsilon_ms: eps,
            ptp_device: PathBuf::from("/dev/ptp0"),
        }
    }

    fn mock_cfg(eps: u64) -> TrueTimeConfig {
        TrueTimeConfig {
            source: TrueTimeSource::Mock,
            epsilon_ms: eps,
            ptp_device: PathBuf::from("/dev/ptp0"),
        }
    }

    #[test]
    fn ntp_oracle_reports_configured_epsilon() {
        let metrics = Metrics::new();
        let tt = build_truetime(&ntp_cfg(11), &metrics).unwrap();
        let i = tt.now();
        // 2epsilon == 22; allow +/-1 ms drift caused by SystemTime tick between
        // earliest/latest reads - the wrapper keeps width exact.
        assert_eq!(i.width_ms(), 22);
    }

    #[test]
    fn mock_oracle_records_wait_duration_metric() {
        let metrics = Metrics::new();
        let tt = build_truetime(&mock_cfg(0), &metrics).unwrap();
        // Force a non-zero wait by demanding a deadline above the
        // mock's seeded time. Mock skips real sleep, so the recorded
        // duration is dominated by the loop overhead - non-zero count
        // is what we assert, not the magnitude.
        let now = tt.now().earliest;
        tt.wait_until_past(now.saturating_add(1));
        let rendered = metrics.render();
        assert!(
            rendered.contains("rhizome_commit_wait_duration_seconds_count 1"),
            "metric not incremented: {rendered}"
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn ptp_unsupported_outside_linux() {
        let metrics = Metrics::new();
        let cfg = TrueTimeConfig {
            source: TrueTimeSource::Ptp,
            epsilon_ms: 1,
            ptp_device: PathBuf::from("/dev/ptp0"),
        };
        let err = build_truetime(&cfg, &metrics).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(_)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ptp_missing_device_surfaces_invalid_config() {
        let metrics = Metrics::new();
        let cfg = TrueTimeConfig {
            source: TrueTimeSource::Ptp,
            epsilon_ms: 1,
            ptp_device: PathBuf::from("/definitely/does/not/exist/ptp"),
        };
        let err = build_truetime(&cfg, &metrics).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(msg) if msg.contains("PTP device")));
    }
}
