//! Configuration for a single raft group running on this node.
//!
//! Wraps a subset of `raft::Config` with the fields callers actually
//! need to tune, plus our own fields (group id, peer list, tick
//! cadence) that live outside the raft-rs core.

use std::time::Duration;

#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// This node's id within the raft group. Must be non-zero.
    pub id: u64,
    /// Shard/group id this raft instance belongs to; used as the key
    /// prefix in `bedrock` CFs and to route envelopes through the
    /// transport.
    pub group_id: u32,
    /// Initial voter set (including `self.id`) used to bootstrap the
    /// group when storage has no prior conf state.
    pub peers: Vec<u64>,
    pub election_tick: usize,
    pub heartbeat_tick: usize,
    /// Wall-clock interval between `raw_node.tick()` calls. Raft's
    /// logical clock derives from this - shorter ticks = faster
    /// failover at the cost of more CPU and message traffic.
    pub tick_interval: Duration,
    pub max_size_per_msg: u64,
    pub max_inflight_msgs: usize,
    pub pre_vote: bool,
    pub check_quorum: bool,
}

impl RaftConfig {
    /// Sensible single-node defaults for tests and local development.
    /// A single-voter group elects itself as soon as it ticks past
    /// `election_tick`.
    #[must_use]
    pub fn single_node(id: u64, group_id: u32) -> Self {
        Self {
            id,
            group_id,
            peers: vec![id],
            election_tick: 10,
            heartbeat_tick: 1,
            tick_interval: Duration::from_millis(20),
            max_size_per_msg: 1 << 20,
            max_inflight_msgs: 256,
            pre_vote: true,
            check_quorum: true,
        }
    }

    /// Defaults for a multi-voter cluster test rig. Peers must include
    /// `id`. Election timing is kept aggressive so failover tests
    /// resolve well inside the two-second failover budget:
    /// `election_tick * tick_interval ~= 100 ms` of silence before a
    /// follower campaigns. Production callers should pick their own
    /// cadence based on expected network jitter.
    #[must_use]
    pub fn cluster(id: u64, group_id: u32, peers: Vec<u64>) -> Self {
        Self {
            id,
            group_id,
            peers,
            election_tick: 5,
            heartbeat_tick: 1,
            tick_interval: Duration::from_millis(20),
            max_size_per_msg: 1 << 20,
            max_inflight_msgs: 256,
            pre_vote: true,
            check_quorum: true,
        }
    }

    pub(crate) fn to_raft(&self, applied: u64) -> raft::Config {
        raft::Config {
            id: self.id,
            election_tick: self.election_tick,
            heartbeat_tick: self.heartbeat_tick,
            applied,
            max_size_per_msg: self.max_size_per_msg,
            max_inflight_msgs: self.max_inflight_msgs,
            pre_vote: self.pre_vote,
            check_quorum: self.check_quorum,
            ..Default::default()
        }
    }
}
