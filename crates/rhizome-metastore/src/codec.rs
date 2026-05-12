//! Key namespace + value encoding for control-plane state.
//!
//! Keys are UTF-8 paths (kept human-readable for `etcdctl`-style
//! debugging through `Read`). Values are JSON-encoded so Kotlin can
//! deserialise them without sharing a Rust-native binary format.

use serde::{Deserialize, Serialize};

pub const PREFIX_LEADER: &str = "/control/leader";
pub const PREFIX_WAIT: &str = "/control/deadlock/wait/";
pub const PREFIX_ABORTS: &str = "/control/deadlock/aborts/";

#[must_use]
pub fn wait_key(shard_id: u32) -> String {
    format!("{PREFIX_WAIT}{shard_id}")
}

#[must_use]
pub fn abort_key(tx_id: u64) -> String {
    format!("{PREFIX_ABORTS}{tx_id}")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeaderLease {
    pub holder_id: u64,
    pub expire_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WaitSnapshot {
    pub shard_id: u32,
    pub edges: Vec<WaitEdge>,
    pub costs: Vec<TxCost>,
    pub reported_at_ms: u64,
    pub expire_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WaitEdge {
    pub waiter: u64,
    pub holder: u64,
    pub lock_key_hex: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TxCost {
    pub tx_id: u64,
    pub op_count: u64,
    pub started_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecentAbort {
    pub tx_id: u64,
    pub cycle: Vec<u64>,
    pub chosen_at_ms: u64,
    pub expire_ms: u64,
}

#[must_use]
pub fn is_wait_key(key: &str) -> bool {
    key.starts_with(PREFIX_WAIT)
}

#[must_use]
pub fn is_abort_key(key: &str) -> bool {
    key.starts_with(PREFIX_ABORTS)
}

#[must_use]
pub fn is_leader_key(key: &str) -> bool {
    key == PREFIX_LEADER
}

/// Extract the `shard_id` suffix from a wait-key, or `None` if the
/// key is malformed. Used by the watch-publish path to avoid parsing
/// twice.
#[must_use]
pub fn parse_wait_shard(key: &str) -> Option<u32> {
    key.strip_prefix(PREFIX_WAIT)?.parse().ok()
}

/// Extract the `tx_id` suffix from an abort-key.
#[must_use]
pub fn parse_abort_tx(key: &str) -> Option<u64> {
    key.strip_prefix(PREFIX_ABORTS)?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_key_roundtrip() {
        let key = wait_key(42);
        assert_eq!(key, "/control/deadlock/wait/42");
        assert!(is_wait_key(&key));
        assert_eq!(parse_wait_shard(&key), Some(42));
    }

    #[test]
    fn abort_key_roundtrip() {
        let key = abort_key(u64::MAX);
        assert_eq!(key, format!("/control/deadlock/aborts/{}", u64::MAX));
        assert!(is_abort_key(&key));
        assert_eq!(parse_abort_tx(&key), Some(u64::MAX));
    }

    #[test]
    fn leader_key_is_singleton() {
        assert!(is_leader_key(PREFIX_LEADER));
        assert!(!is_leader_key("/control/leader/foo"));
    }

    #[test]
    fn wait_snapshot_json_parity() {
        let snap = WaitSnapshot {
            shard_id: 1,
            edges: vec![WaitEdge {
                waiter: 10,
                holder: 20,
                lock_key_hex: "deadbeef".into(),
            }],
            costs: vec![TxCost {
                tx_id: 10,
                op_count: 3,
                started_ms: 1_700_000_000_000,
            }],
            reported_at_ms: 1_700_000_000_100,
            expire_ms: 1_700_000_000_500,
        };
        let j = serde_json::to_string(&snap).unwrap();
        let back: WaitSnapshot = serde_json::from_str(&j).unwrap();
        assert_eq!(snap, back);
    }

    #[test]
    fn leader_lease_json_parity() {
        let lease = LeaderLease {
            holder_id: 7,
            expire_ms: 1_700_000_000_000,
        };
        let j = serde_json::to_string(&lease).unwrap();
        let back: LeaderLease = serde_json::from_str(&j).unwrap();
        assert_eq!(lease, back);
    }

    #[test]
    fn recent_abort_json_parity() {
        let ra = RecentAbort {
            tx_id: 42,
            cycle: vec![1, 2, 3, 1],
            chosen_at_ms: 1_700_000_000_000,
            expire_ms: 1_700_000_005_000,
        };
        let j = serde_json::to_string(&ra).unwrap();
        let back: RecentAbort = serde_json::from_str(&j).unwrap();
        assert_eq!(ra, back);
    }
}
