//! Reusable raft maintenance loops shared between `rhizome-node`
//! and `rhizome-metastore`. Each loop is a tokio task that ticks on
//! a fixed cadence and calls a method on [`RaftNodeHandle`]; the
//! caller wires telemetry through a free-standing observer callback
//! so this crate stays free of `prometheus-client` deps.
//!
//! Currently exposes:
//!
//! * [`spawn_raft_compaction_loop`] - periodic
//!   [`RaftNodeHandle::compact_log`].

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time;
use tracing::{info, warn};

use crate::node::{CompactReport, RaftNodeHandle};

/// Observer fired once per successful raft-log compaction tick.
/// `rhizome-node` and `rhizome-metastore` use this to bump
/// per-binary metric series without forcing this crate to depend on
/// `prometheus-client`.
pub type CompactionObserver = Arc<dyn Fn(&CompactReport) + Send + Sync>;

/// Spawn the periodic raft-log compaction loop. Returns
/// `None` when `interval_secs == 0` (operators may want to drive
/// compaction out-of-band; callers can disable the built-in loop
/// without losing the rest of the binary). Otherwise returns a
/// `oneshot::Sender<()>` - drop or send to drain the loop.
///
/// `retain_log_entries` is passed through to
/// [`RaftNodeHandle::compact_log`]. The handle is the source of
/// truth for `applied_index`, so the loop never races against
/// in-flight applies.
///
/// `on_pass` runs on **every** successful tick - including ones
/// that dropped zero entries. The absence of new ticks on the
/// metric series fed by `on_pass` is itself a signal that the loop
/// has died.
#[must_use]
pub fn spawn_raft_compaction_loop(
    raft_handle: Arc<RaftNodeHandle>,
    interval_secs: u64,
    retain_log_entries: u64,
    on_pass: CompactionObserver,
) -> Option<oneshot::Sender<()>> {
    if interval_secs == 0 {
        info!("raft compaction loop disabled (interval_secs = 0)");
        return None;
    }
    let (tx, mut rx) = oneshot::channel();
    info!(
        interval_secs,
        retain_log_entries, "spawning raft compaction loop"
    );
    tokio::spawn(async move {
        let mut tick = time::interval(Duration::from_secs(interval_secs));
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut rx => {
                    info!("raft compaction loop draining");
                    return;
                }
                _ = tick.tick() => {
                    match raft_handle.compact_log(retain_log_entries).await {
                        Ok(report) => {
                            on_pass(&report);
                            tracing::debug!(
                                applied_index = report.applied_index,
                                compacted_to_index = report.compacted_to_index,
                                log_entries_dropped = report.log_entries_dropped,
                                "raft compaction tick"
                            );
                        }
                        Err(e) => warn!(%e, "raft compaction tick failed"),
                    }
                }
            }
        }
    });
    Some(tx)
}
