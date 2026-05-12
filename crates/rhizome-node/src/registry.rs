//! Cluster registry: who is in the cluster and which shards they own.
//!
//! The registry abstracts etcd so that:
//!
//! * unit tests can run against an in-memory fake;
//! * single-node dev can skip etcd entirely;
//! * a future replacement (Consul, static files) can plug in without
//!   touching the node's startup code.
//!
//! Keyspace (etcd):
//!
//! ```text
//! /rhizome/nodes/<id>   -> NodeEntry  (json)
//! /rhizome/shards/<id>  -> ShardEntry (json)
//! ```
//!
//! Surface here is deliberately narrow - `register_node` +
//! `list_nodes` + `list_shards` - exactly what the node needs to
//! boot and announce itself. Shard placement *writes* and live
//! `watch` streams live in the Kotlin orchestrator; the node is a
//! read-only consumer of the shard table.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::{NodeError, Result};

/// One node's advertisement in the registry.
///
/// `client_addr` and `peer_addr` are stored as opaque `host:port`
/// strings rather than `SocketAddr`: etcd carries whatever the node
/// wrote via `--advertise-*`, which for Docker / Kubernetes is a DNS
/// name and only resolves to an IP at dial time. Callers format them
/// directly into a gRPC URL (`http://{peer_addr}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeEntry {
    pub id: u64,
    pub client_addr: String,
    pub peer_addr: String,
}

/// One shard's replica set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardEntry {
    pub id: u64,
    pub replicas: Vec<u64>,
    pub leader: Option<u64>,
}

/// Minimal registry surface the node cares about at startup.
///
/// Implementations must be cheap to clone (they are typically thin
/// `Arc` wrappers around a connection or in-memory map) so the node
/// can hand copies to background tasks.
#[async_trait]
pub trait Registry: Send + Sync {
    async fn register_node(&self, entry: &NodeEntry) -> Result<()>;
    async fn unregister_node(&self, id: u64) -> Result<()>;
    async fn list_nodes(&self) -> Result<Vec<NodeEntry>>;
    async fn list_shards(&self) -> Result<Vec<ShardEntry>>;
}

/// In-process registry used by tests and single-node dev runs. The
/// state lives behind an `Arc<Mutex<_>>` so clones observe the same
/// map - this matches how `EtcdRegistry` behaves (a single backend
/// visible through multiple client handles).
#[derive(Debug, Clone, Default)]
pub struct InMemoryRegistry {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Debug, Default)]
struct Inner {
    nodes: HashMap<u64, NodeEntry>,
    shards: HashMap<u64, ShardEntry>,
}

impl InMemoryRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Seed a shard entry. Not on the trait - shards are written by
    /// the orchestrator, but tests need a way to pre-populate them.
    pub fn put_shard(&self, shard: ShardEntry) {
        self.inner.lock().unwrap().shards.insert(shard.id, shard);
    }
}

#[async_trait]
impl Registry for InMemoryRegistry {
    async fn register_node(&self, entry: &NodeEntry) -> Result<()> {
        self.inner
            .lock()
            .unwrap()
            .nodes
            .insert(entry.id, entry.clone());
        Ok(())
    }

    async fn unregister_node(&self, id: u64) -> Result<()> {
        self.inner.lock().unwrap().nodes.remove(&id);
        Ok(())
    }

    async fn list_nodes(&self) -> Result<Vec<NodeEntry>> {
        let mut out: Vec<NodeEntry> = self.inner.lock().unwrap().nodes.values().cloned().collect();
        out.sort_by_key(|n| n.id);
        Ok(out)
    }

    async fn list_shards(&self) -> Result<Vec<ShardEntry>> {
        let mut out: Vec<ShardEntry> = self
            .inner
            .lock()
            .unwrap()
            .shards
            .values()
            .cloned()
            .collect();
        out.sort_by_key(|s| s.id);
        Ok(out)
    }
}

/// etcd-backed registry. Production deployments point at an etcd
/// cluster here; single-node dev and tests use [`InMemoryRegistry`].
///
/// This is intentionally a narrow shim - the keyspace layout is the
/// contract, not the client library. If the etcd client ever needs
/// to be swapped out, callers still see [`Registry`].
#[derive(Clone)]
pub struct EtcdRegistry {
    client: etcd_client::Client,
}

impl std::fmt::Debug for EtcdRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdRegistry").finish_non_exhaustive()
    }
}

fn node_key(id: u64) -> String {
    format!("/rhizome/nodes/{id}")
}

fn shard_key(id: u64) -> String {
    format!("/rhizome/shards/{id}")
}

const NODES_PREFIX: &str = "/rhizome/nodes/";
const SHARDS_PREFIX: &str = "/rhizome/shards/";

impl EtcdRegistry {
    /// Connect to an etcd cluster. `endpoints` is the same comma-less
    /// form [`etcd_client::Client::connect`] expects.
    pub async fn connect<E: AsRef<str>>(endpoints: &[E]) -> Result<Self> {
        let client = etcd_client::Client::connect(endpoints, None)
            .await
            .map_err(|e| NodeError::Registry(format!("connect: {e}")))?;
        Ok(Self { client })
    }

    /// Overwrite a shard entry. Used by the leader-publisher loop to
    /// announce raft leader changes so the gateway's `ClusterView`
    /// re-routes after a failover. Last-write-wins; the orchestrator
    /// owns the replica set, the leader field is the node's to update.
    pub async fn put_shard(&self, entry: &ShardEntry) -> Result<()> {
        let payload = serde_json::to_vec(entry)
            .map_err(|e| NodeError::Registry(format!("serialize shard: {e}")))?;
        let mut client = self.client.clone();
        client
            .put(shard_key(entry.id), payload, None)
            .await
            .map_err(|e| NodeError::Registry(format!("put shard: {e}")))?;
        Ok(())
    }
}

#[async_trait]
impl Registry for EtcdRegistry {
    async fn register_node(&self, entry: &NodeEntry) -> Result<()> {
        let payload = serde_json::to_vec(entry)
            .map_err(|e| NodeError::Registry(format!("serialize node: {e}")))?;
        let mut client = self.client.clone();
        client
            .put(node_key(entry.id), payload, None)
            .await
            .map_err(|e| NodeError::Registry(format!("put node: {e}")))?;
        Ok(())
    }

    async fn unregister_node(&self, id: u64) -> Result<()> {
        let mut client = self.client.clone();
        client
            .delete(node_key(id), None)
            .await
            .map_err(|e| NodeError::Registry(format!("delete node: {e}")))?;
        Ok(())
    }

    async fn list_nodes(&self) -> Result<Vec<NodeEntry>> {
        let mut client = self.client.clone();
        let opts = etcd_client::GetOptions::new().with_prefix();
        let resp = client
            .get(NODES_PREFIX, Some(opts))
            .await
            .map_err(|e| NodeError::Registry(format!("list nodes: {e}")))?;
        resp.kvs()
            .iter()
            .map(|kv| {
                serde_json::from_slice::<NodeEntry>(kv.value())
                    .map_err(|e| NodeError::Registry(format!("decode node: {e}")))
            })
            .collect()
    }

    async fn list_shards(&self) -> Result<Vec<ShardEntry>> {
        let mut client = self.client.clone();
        let opts = etcd_client::GetOptions::new().with_prefix();
        let resp = client
            .get(SHARDS_PREFIX, Some(opts))
            .await
            .map_err(|e| NodeError::Registry(format!("list shards: {e}")))?;
        resp.kvs()
            .iter()
            .map(|kv| {
                serde_json::from_slice::<ShardEntry>(kv.value())
                    .map_err(|e| NodeError::Registry(format!("decode shard: {e}")))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> String {
        format!("127.0.0.1:{port}")
    }

    fn node(id: u64) -> NodeEntry {
        NodeEntry {
            id,
            client_addr: addr(7000 + u16::try_from(id).unwrap()),
            peer_addr: addr(7100 + u16::try_from(id).unwrap()),
        }
    }

    #[tokio::test]
    async fn register_then_list_round_trips() {
        let reg = InMemoryRegistry::new();
        reg.register_node(&node(1)).await.unwrap();
        reg.register_node(&node(2)).await.unwrap();
        let nodes = reg.list_nodes().await.unwrap();
        assert_eq!(nodes, vec![node(1), node(2)]);
    }

    #[tokio::test]
    async fn unregister_removes_entry() {
        let reg = InMemoryRegistry::new();
        reg.register_node(&node(1)).await.unwrap();
        reg.register_node(&node(2)).await.unwrap();
        reg.unregister_node(1).await.unwrap();
        assert_eq!(reg.list_nodes().await.unwrap(), vec![node(2)]);
    }

    #[tokio::test]
    async fn re_register_replaces_existing_entry() {
        let reg = InMemoryRegistry::new();
        reg.register_node(&node(1)).await.unwrap();
        let mut updated = node(1);
        updated.client_addr = addr(9999);
        reg.register_node(&updated).await.unwrap();
        let got = reg.list_nodes().await.unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].client_addr, addr(9999));
    }

    #[tokio::test]
    async fn list_nodes_is_sorted_by_id() {
        let reg = InMemoryRegistry::new();
        for id in [5u64, 2, 7, 1] {
            reg.register_node(&node(id)).await.unwrap();
        }
        let ids: Vec<u64> = reg
            .list_nodes()
            .await
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert_eq!(ids, vec![1, 2, 5, 7]);
    }

    #[tokio::test]
    async fn clone_shares_backing_state() {
        let reg = InMemoryRegistry::new();
        let clone = reg.clone();
        reg.register_node(&node(1)).await.unwrap();
        assert_eq!(clone.list_nodes().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn shards_round_trip() {
        let reg = InMemoryRegistry::new();
        reg.put_shard(ShardEntry {
            id: 0,
            replicas: vec![1, 2, 3],
            leader: Some(1),
        });
        reg.put_shard(ShardEntry {
            id: 1,
            replicas: vec![2, 3, 4],
            leader: None,
        });
        let shards = reg.list_shards().await.unwrap();
        assert_eq!(shards.len(), 2);
        assert_eq!(shards[0].id, 0);
        assert_eq!(shards[0].leader, Some(1));
        assert_eq!(shards[1].replicas, vec![2, 3, 4]);
    }

    #[test]
    fn node_entry_json_round_trips() {
        let n = node(42);
        let bytes = serde_json::to_vec(&n).unwrap();
        let back: NodeEntry = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(n, back);
    }
}
