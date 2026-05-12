//! Bridge between orchestrator decisions and raft membership.
//!
//! The orchestrator (Kotlin control plane) reconciles replica sets
//! by writing `ShardEntry` rows into `/rhizome/shards/<id>`. Until
//! this module existed those writes were advisory - the nodes never
//! turned a "your shard should have these replicas" diff into an
//! actual `ConfChange`, so L1 self-healing was cosmetic. This task
//! closes that gap:
//!
//! 1. Poll the registry for this node's shard at a small cadence
//!    (etcd watch would be nicer; a poll keeps the trait surface
//!    narrow and is cheap enough for current cluster sizes -
//!    bench when this becomes hot).
//! 2. Compare the registry's target replica set against raft's
//!    locally-committed `ConfState` voter list.
//! 3. If they differ, resolve any new peer's gRPC address from the
//!    node registry, register it with the `RaftPeerPool` so
//!    replication can reach it, then propose one raft
//!    `ConfChange::{AddNode, RemoveNode}`.
//!
//! One conf change per tick on purpose: raft-rs refuses overlapping
//! changes, and quorum recalculation on every apply means even two
//! logically-consecutive changes (add X, then remove Y) need the
//! first to land before the second can be evaluated. Letting the
//! loop converge one step at a time keeps the reasoning local.
//!
//! The loop only proposes from the raft leader. Followers still run
//! the poll - cheap - but short-circuit before calling
//! `propose_conf_change` so we don't spam `ProposalDropped` errors.
//! On a leader change the new leader picks up on its next tick.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use clockwork_ferryman::{RaftNodeHandle, RaftPeerPool};
use raft::eraftpb::{ConfChange, ConfChangeType};
use tokio::sync::oneshot;

use crate::error::Result;
use crate::registry::Registry;

/// Minimum poll cadence. Tests run at a much shorter interval; the
/// production default (~500ms) balances reconcile latency against
/// etcd load.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Configuration for a single-shard applier instance.
#[derive(Clone, Debug)]
pub struct AutonomyApplierConfig {
    /// This node's id. Used to gate leader-only proposals.
    pub self_id: u64,
    /// Registry shard id. The current binary runs a single shard
    /// per node, but the plumbing is already multi-shard-aware so
    /// the same loop can be reused once raft groups are per-shard.
    pub shard_id: u64,
    /// How often to poll the registry. Short enough that a restart
    /// or failover reconciles quickly, long enough that etcd doesn't
    /// see a pointless read storm.
    pub poll_interval: Duration,
    /// when true, peer endpoints are dialed via `https://` so
    /// tonic wraps the channel in TLS. When false (`--insecure`),
    /// `http://` plaintext is used. Mismatch with server-side TLS
    /// state causes "h2 protocol error" on the next AppendEntries.
    pub tls_enabled: bool,
}

impl AutonomyApplierConfig {
    #[must_use]
    pub fn new(self_id: u64, shard_id: u64) -> Self {
        Self {
            self_id,
            shard_id,
            poll_interval: DEFAULT_POLL_INTERVAL,
            tls_enabled: false,
        }
    }
}

/// Long-running task that turns `ShardEntry` diffs into raft
/// `ConfChange` proposals. Spawned once per node; dropped via the
/// shutdown oneshot from [`AutonomyApplier::run`].
pub struct AutonomyApplier {
    cfg: AutonomyApplierConfig,
    registry: Arc<dyn Registry>,
    raft: Arc<RaftNodeHandle>,
    peer_pool: RaftPeerPool,
}

impl AutonomyApplier {
    #[must_use]
    pub fn new(
        cfg: AutonomyApplierConfig,
        registry: Arc<dyn Registry>,
        raft: Arc<RaftNodeHandle>,
        peer_pool: RaftPeerPool,
    ) -> Self {
        Self {
            cfg,
            registry,
            raft,
            peer_pool,
        }
    }

    /// Drive the loop until `shutdown` fires. Transient failures
    /// (network blips, a missing shard row during startup) are
    /// logged and retried on the next tick; only a lost raft handle
    /// terminates the loop.
    pub async fn run(self, mut shutdown: oneshot::Receiver<()>) {
        let mut tick = tokio::time::interval(self.cfg.poll_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if let Err(e) = self.reconcile().await {
                        tracing::warn!(%e, shard = self.cfg.shard_id, "autonomy reconcile failed");
                    }
                }
                _ = &mut shutdown => {
                    tracing::info!(shard = self.cfg.shard_id, "autonomy applier shutting down");
                    return;
                }
            }
        }
    }

    /// One reconcile pass. Public for test injection - production
    /// code only calls `run`.
    pub async fn reconcile(&self) -> Result<()> {
        let leader_id = self
            .raft
            .leader_id()
            .await
            .map_err(crate::error::NodeError::from)?;
        if leader_id != self.cfg.self_id {
            return Ok(());
        }

        let target = {
            let mut all = self.registry.list_shards().await?;
            match all.iter().position(|s| s.id == self.cfg.shard_id) {
                Some(idx) => all.swap_remove(idx),
                None => return Ok(()),
            }
        };
        // Only care about shards this node is supposed to own - the
        // orchestrator may re-home a shard, but once we're out of
        // the replica set it's not our job to propose changes.
        if !target.replicas.contains(&self.cfg.self_id) {
            return Ok(());
        }

        let current: HashSet<u64> = self
            .raft
            .voters()
            .await
            .map_err(crate::error::NodeError::from)?
            .into_iter()
            .collect();
        let desired: HashSet<u64> = target.replicas.iter().copied().collect();

        // Additions first - a new replica should be reachable before
        // we start removing the old ones; otherwise we could churn
        // under-replicated while raft catches the new voter up.
        if let Some(&to_add) = desired.difference(&current).min() {
            self.register_peer_endpoint(to_add).await?;
            let mut cc = ConfChange::default();
            cc.set_change_type(ConfChangeType::AddNode);
            cc.set_node_id(to_add);
            tracing::info!(
                shard = self.cfg.shard_id,
                add = to_add,
                "proposing AddNode conf change"
            );
            self.raft
                .propose_conf_change(cc)
                .await
                .map_err(crate::error::NodeError::from)?;
            return Ok(());
        }

        if let Some(&to_remove) = current.difference(&desired).min() {
            let mut cc = ConfChange::default();
            cc.set_change_type(ConfChangeType::RemoveNode);
            cc.set_node_id(to_remove);
            tracing::info!(
                shard = self.cfg.shard_id,
                remove = to_remove,
                "proposing RemoveNode conf change"
            );
            self.raft
                .propose_conf_change(cc)
                .await
                .map_err(crate::error::NodeError::from)?;
        }
        Ok(())
    }

    /// Look up a peer's gRPC address in the node registry and make
    /// sure the peer pool can dial it. Silently tolerates a missing
    /// `NodeEntry` - the new voter may not have registered yet, and
    /// raft will keep retrying until it does.
    async fn register_peer_endpoint(&self, peer_id: u64) -> Result<()> {
        if peer_id == self.cfg.self_id {
            return Ok(());
        }
        let nodes = self.registry.list_nodes().await?;
        if let Some(entry) = nodes.into_iter().find(|n| n.id == peer_id) {
            let scheme = if self.cfg.tls_enabled {
                "https"
            } else {
                "http"
            };
            self.peer_pool
                .register_peer(peer_id, format!("{scheme}://{}", entry.peer_addr))
                .await;
        } else {
            tracing::warn!(
                peer = peer_id,
                "conf change adds peer not yet in node registry; raft will retry replication"
            );
        }
        Ok(())
    }
}
