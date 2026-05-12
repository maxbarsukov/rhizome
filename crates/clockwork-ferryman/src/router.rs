//! Inbound-envelope fan-out keyed by raft group id.
//!
//! The transport delivers envelopes without interpreting them; this
//! router decodes the wrapped raft message and routes it into the
//! per-group mpsc that the node loop drains. Groups that have not
//! been registered are dropped with a warn-level trace rather than
//! erroring - a message for a no-longer-hosted group is expected
//! after a reconfiguration, not a protocol violation.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use raft::eraftpb::Message as RaftMessage;
use rhizome_proto::v1::{RaftEnvelope, SnapshotChunk};
use tokio::sync::{mpsc, RwLock};
use tonic::Streaming;

use crate::error::{ClockworkError, Result};
use crate::transport::{decode_raft_message, RaftInbox};

#[derive(Clone, Default)]
pub struct GroupRouter {
    routes: Arc<RwLock<HashMap<u64, mpsc::UnboundedSender<RaftMessage>>>>,
}

impl GroupRouter {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register (or replace) the inbound channel for a raft group.
    pub async fn register(&self, group_id: u64, tx: mpsc::UnboundedSender<RaftMessage>) {
        self.routes.write().await.insert(group_id, tx);
    }

    /// Drop the channel for a raft group; subsequent envelopes for
    /// that group are silently discarded.
    pub async fn unregister(&self, group_id: u64) {
        self.routes.write().await.remove(&group_id);
    }
}

#[async_trait]
impl RaftInbox for GroupRouter {
    async fn deliver(&self, envelope: RaftEnvelope) -> Result<()> {
        let msg = decode_raft_message(&envelope.raft_message)?;
        let routes = self.routes.read().await;
        let Some(tx) = routes.get(&envelope.group_id) else {
            tracing::warn!(group = envelope.group_id, "no route for envelope, dropping");
            return Ok(());
        };
        tx.send(msg).map_err(|_| {
            ClockworkError::InvalidState(format!("group {} receiver closed", envelope.group_id))
        })
    }

    async fn install_snapshot(&self, _chunks: Streaming<SnapshotChunk>) -> Result<()> {
        Err(ClockworkError::InvalidState(
            "snapshot install not yet wired".into(),
        ))
    }
}
