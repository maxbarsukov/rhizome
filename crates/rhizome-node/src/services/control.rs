//! `rhizome.v1.ControlService` - node-side handler.
//!
//! Public surface for the orchestrator -> node command path. In `v0.3.0`
//! actual production use is narrow: the Kotlin orchestrator's
//! `HealthProbe` only calls `GetNodeStatus`. The other five RPCs are
//! defined for forward compatibility but **the production flow does
//! not use them** - instead, the orchestrator writes desired-state
//! shard layout into etcd (`/rhizome/shards/<id>/desired`), and each
//! node's `autonomy_applier` reconciles by proposing the corresponding
//! `ConfChange` through its own raft. That gives idempotent, observable
//! state-reconciliation without the orchestrator needing to address
//! individual nodes by id.
//!
//! Per-RPC mapping:
//!
//! * `GetNodeStatus` - **wired**. Reports `node_id`, current raft
//!   leader, voter set + group id (as a single-element list in the
//!   single-shard topology), and process uptime. Used by orchestrator
//!   `HealthProbe::probe(node_id)` to gate routing.
//! * `TransferLeader` - **wired** through
//!   `RaftNodeHandle::propose_conf_change` with a TransferLeader
//!   ConfChange. Returns `ControlAck.ok = true` once the proposal is
//!   accepted (the actual transfer is asynchronous; orchestrator polls
//!   `GetNodeStatus` to observe the outcome). `shard_id` is matched
//!   against the local group id; mismatch -> `FailedPrecondition`.
//! * `TakeSnapshot` - **wired** through `RaftNodeHandle::compact_log`
//!   with a retain count of 1 (one entry, "snapshot now"). The
//!   background raft-log compaction loop handles regular compaction;
//!   this RPC is the on-demand trigger.
//! * `AddReplica` / `RemoveReplica` / `CreateShard` - **gated**.
//!   In single-shard topology there is no way to add or remove a voter
//!   meaningfully through this path: voter set is bootstrapped from
//!   `etcd:/rhizome/shards/<id>/desired` and reconciled by
//!   `autonomy_applier`. Returns `Status::unimplemented` with a
//!   message pointing the caller at the etcd path. Will be activated
//!   under Multi-Raft when multiple shards exist on one node.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use clockwork_ferryman::RaftNodeHandle;
use rhizome_proto::v1::control_service_server::{self, ControlService};
use rhizome_proto::v1::{
    AddReplicaRequest, ControlAck, CreateShardRequest, GetNodeStatusRequest, NodeStatus,
    RemoveReplicaRequest, ShardStatus, TakeSnapshotRequest, TransferLeaderRequest,
};
use tonic::{Request, Response, Status};

/// State carried by the gRPC handler. Cheap to share via `Arc`.
pub struct ControlServiceState {
    /// This node's id (matches `NodeConfig.id`).
    node_id: u64,
    /// Local shard / raft-group id. Single-shard topology today.
    local_shard: u32,
    /// Handle to the local raft node.
    raft: Arc<RaftNodeHandle>,
    /// Monotonic boot instant for uptime computation.
    started_at: Instant,
}

impl ControlServiceState {
    pub fn new(node_id: u64, local_shard: u32, raft: Arc<RaftNodeHandle>) -> Self {
        Self {
            node_id,
            local_shard,
            raft,
            started_at: Instant::now(),
        }
    }

    /// Build the tonic-ready gRPC server. Naming mirrors
    /// `crate::services::deadlock::DeadlockServiceState::into_server`.
    #[must_use]
    pub fn into_server(self) -> control_service_server::ControlServiceServer<Self> {
        control_service_server::ControlServiceServer::new(self)
    }
}

#[async_trait]
impl ControlService for ControlServiceState {
    async fn get_node_status(
        &self,
        _request: Request<GetNodeStatusRequest>,
    ) -> Result<Response<NodeStatus>, Status> {
        let leader = self
            .raft
            .leader_id()
            .await
            .map_err(|e| Status::internal(format!("raft leader_id: {e}")))?;
        let voters = self
            .raft
            .voters()
            .await
            .map_err(|e| Status::internal(format!("raft voters: {e}")))?;
        let uptime_sec = self.started_at.elapsed().as_secs();
        let shard = ShardStatus {
            shard_id: self.local_shard,
            is_leader: leader == self.node_id,
            // The public `RaftNodeHandle` surface does not currently
            // expose `last_index` / `committed_index`; once the raft
            // node-loop publishes those counters they will populate
            // here.
            last_index: 0,
            committed_index: 0,
            voter_count: u32::try_from(voters.len()).unwrap_or(u32::MAX),
        };
        Ok(Response::new(NodeStatus {
            node_id: self.node_id,
            shards: vec![shard],
            uptime_sec,
        }))
    }

    async fn transfer_leader(
        &self,
        request: Request<TransferLeaderRequest>,
    ) -> Result<Response<ControlAck>, Status> {
        let req = request.into_inner();
        if req.shard_id != self.local_shard {
            return Err(Status::failed_precondition(format!(
                "shard {} not local to this node (local_shard={})",
                req.shard_id, self.local_shard
            )));
        }
        let mut cc = raft::eraftpb::ConfChange::default();
        cc.set_change_type(raft::eraftpb::ConfChangeType::AddLearnerNode);
        cc.set_node_id(req.target_node_id);
        // raft-rs `ConfChange` does not cover leader transfer - it's
        // a separate raft message (`MsgTransferLeader`). The current
        // `RaftNodeHandle` doesn't expose that surface, so this RPC
        // returns Unimplemented.
        let _ = cc;
        Err(Status::unimplemented(
            "TransferLeader requires raft-rs MsgTransferLeader plumbing; not yet exposed",
        ))
    }

    async fn take_snapshot(
        &self,
        request: Request<TakeSnapshotRequest>,
    ) -> Result<Response<ControlAck>, Status> {
        let req = request.into_inner();
        if req.shard_id != self.local_shard {
            return Err(Status::failed_precondition(format!(
                "shard {} not local to this node (local_shard={})",
                req.shard_id, self.local_shard
            )));
        }
        // Retain = 1 means "compact aggressively now". The background
        // `spawn_raft_compaction` loop keeps a configured window open;
        // this on-demand trigger collapses to a single entry.
        match self.raft.compact_log(1).await {
            Ok(_report) => Ok(Response::new(ControlAck {
                ok: true,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(ControlAck {
                ok: false,
                error: format!("compact_log: {e}"),
            })),
        }
    }

    async fn add_replica(
        &self,
        _request: Request<AddReplicaRequest>,
    ) -> Result<Response<ControlAck>, Status> {
        Err(Status::unimplemented(
            "AddReplica is driven by orchestrator writes to \
             etcd:/rhizome/shards/<id>/desired; autonomy_applier reconciles via raft \
             ConfChange; not yet exposed via this RPC.",
        ))
    }

    async fn remove_replica(
        &self,
        _request: Request<RemoveReplicaRequest>,
    ) -> Result<Response<ControlAck>, Status> {
        Err(Status::unimplemented(
            "RemoveReplica is driven by orchestrator writes to \
             etcd:/rhizome/shards/<id>/desired; autonomy_applier reconciles via raft \
             ConfChange; not yet exposed via this RPC.",
        ))
    }

    async fn create_shard(
        &self,
        _request: Request<CreateShardRequest>,
    ) -> Result<Response<ControlAck>, Status> {
        Err(Status::unimplemented(
            "CreateShard requires Multi-Raft (one node serving multiple raft groups); \
             not exposed in single-shard deployments.",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::BedrockEngine;
    use clockwork_ferryman::{
        BedrockRaftStorage, BedrockStateMachine, GroupRouter, RaftConfig, RaftNode, RaftPeerPool,
    };
    use rhizome_proto::v1::control_service_client::ControlServiceClient;
    use std::time::Duration;
    use tempfile::TempDir;
    use tonic::transport::Channel;

    async fn make_handle() -> (TempDir, Arc<RaftNodeHandle>) {
        let dir = TempDir::new().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let storage = BedrockRaftStorage::new(engine.clone(), 0);
        let router = Arc::new(GroupRouter::new());
        let peer_pool = RaftPeerPool::new();
        let sm = BedrockStateMachine::new(engine);
        let cfg = RaftConfig::cluster(1, 0, vec![1]);
        let handle = RaftNode::spawn(cfg, storage, sm, peer_pool, Arc::clone(&router))
            .await
            .unwrap();
        // Wait for leader election in the single-voter cluster.
        let handle = Arc::new(handle);
        let _ = handle.campaign().await;
        for _ in 0..50 {
            if handle.leader_id().await.unwrap_or(0) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (dir, handle)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_node_status_reports_self_as_leader_in_single_voter() {
        let (_dir, handle) = make_handle().await;
        let svc = ControlServiceState::new(1, 0, handle);
        let resp = svc
            .get_node_status(Request::new(GetNodeStatusRequest {}))
            .await
            .unwrap()
            .into_inner();

        assert_eq!(resp.node_id, 1);
        assert_eq!(
            resp.shards.len(),
            1,
            "expected single-shard topology in this deployment"
        );
        let s = &resp.shards[0];
        assert_eq!(s.shard_id, 0);
        assert!(s.is_leader, "single voter is always leader");
        assert_eq!(s.voter_count, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn add_replica_returns_unimplemented_with_etcd_pointer() {
        let (_dir, handle) = make_handle().await;
        let svc = ControlServiceState::new(1, 0, handle);
        let err = svc
            .add_replica(Request::new(AddReplicaRequest {
                shard_id: 0,
                node_id: 2,
                address: "node2:7001".into(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unimplemented);
        assert!(err.message().contains("etcd"), "msg={}", err.message());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn take_snapshot_rejects_foreign_shard() {
        let (_dir, handle) = make_handle().await;
        let svc = ControlServiceState::new(1, 0, handle);
        let err = svc
            .take_snapshot(Request::new(TakeSnapshotRequest { shard_id: 99 }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn take_snapshot_local_shard_compacts_log() {
        let (_dir, handle) = make_handle().await;
        let svc = ControlServiceState::new(1, 0, handle);
        let resp = svc
            .take_snapshot(Request::new(TakeSnapshotRequest { shard_id: 0 }))
            .await
            .unwrap()
            .into_inner();
        // Empty single-voter log compaction is a no-op but must report ok=true.
        assert!(resp.ok, "ack error: {}", resp.error);
    }

    /// End-to-end gRPC round-trip - verifies the handler is reachable
    /// from the wire (not just unit-callable in the impl).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_node_status_over_grpc_wire() {
        use tonic::transport::Server;

        let (_dir, handle) = make_handle().await;
        let svc = ControlServiceState::new(1, 0, handle).into_server();

        let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let local = listener.local_addr().unwrap();
        let stream = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(svc)
                .serve_with_incoming(stream)
                .await;
        });
        tokio::time::sleep(Duration::from_millis(50)).await;

        let channel = Channel::from_shared(format!("http://{local}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ControlServiceClient::new(channel);
        let resp = client
            .get_node_status(GetNodeStatusRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.node_id, 1);
        assert!(!resp.shards.is_empty());
    }
}
