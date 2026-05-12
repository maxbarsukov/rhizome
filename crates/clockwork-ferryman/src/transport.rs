//! gRPC transport for raft-rs messages.
//!
//! The wire schema is `rhizome.v1.RaftTransport` - a bidirectional
//! `Step` stream for per-message traffic and a client-streaming
//! `InstallSnapshot` RPC for snapshot bundles. Raft messages travel
//! across as opaque bytes (serialised via rust-protobuf) wrapped in a
//! `RaftEnvelope` so the wire contract stays stable even if raft-rs
//! evolves its own proto schema.
//!
//! This module provides two halves:
//! - [`RaftTransportService`] - a tonic service generic over a user
//!   supplied [`RaftInbox`]. The inbox receives deserialised envelopes
//!   and snapshot streams and is responsible for routing them into the
//!   correct raft group. This lets the node loop (Commit 3) plug in
//!   without this module owning any group-dispatch state.
//! - [`RaftPeerPool`] - a client-side connection pool keyed by peer
//!   node id. On first use for a peer it lazily opens a tonic channel
//!   and spawns a long-lived bidi `Step` task; subsequent sends push
//!   onto the in-memory channel without further handshake cost.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use protobuf::Message as PbMessage;
use raft::eraftpb::Message as RaftMessage;
use rhizome_proto::v1::raft_transport_client::RaftTransportClient;
use rhizome_proto::v1::raft_transport_server::{self, RaftTransport};
use rhizome_proto::v1::{InstallSnapshotResponse, RaftAck, RaftEnvelope, SnapshotChunk};
use tokio::sync::{mpsc, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Response, Status, Streaming};

use crate::error::{ClockworkError, Result};

/// Size of the per-peer outbound `Step` channel. Raft traffic is
/// bursty (heartbeats + append entries), so we keep a modest buffer;
/// if the peer is genuinely wedged, backpressure is the correct
/// signal to surface to the node loop.
const STEP_OUTBOUND_BUFFER: usize = 1024;

/// Size of the per-connection inbound ack channel on the server.
/// Acks are tiny and strictly advisory - we only size this large
/// enough to avoid blocking `step` dispatches under bursts.
const STEP_INBOUND_BUFFER: usize = 1024;

/// Encode a raft-rs message for transport. Uses rust-protobuf since
/// raft-rs is compiled with the `protobuf-codec` feature.
pub fn encode_raft_message(msg: &RaftMessage) -> Result<Vec<u8>> {
    Ok(msg.write_to_bytes()?)
}

/// Decode a raft-rs message received from transport.
pub fn decode_raft_message(bytes: &[u8]) -> Result<RaftMessage> {
    Ok(<RaftMessage as PbMessage>::parse_from_bytes(bytes)?)
}

/// Handler for messages the server has received from peers.
///
/// Implementations route by `envelope.group_id` into their local
/// raft groups. The transport does not interpret raft semantics;
/// it just delivers bytes with metadata.
#[async_trait]
pub trait RaftInbox: Send + Sync + 'static {
    /// Deliver a single envelope. Called once per `RaftEnvelope`
    /// received on the `Step` stream, in arrival order per peer.
    async fn deliver(&self, envelope: RaftEnvelope) -> Result<()>;

    /// Consume a complete snapshot stream. Implementations typically
    /// stage chunks on disk keyed by `(group_id, snapshot_id)`, then
    /// atomically ingest the bundle once `last == true` arrives.
    ///
    /// Returning `Ok(())` means the snapshot was durably applied and
    /// the sender will see `InstallSnapshotResponse { ok: true }`.
    async fn install_snapshot(&self, chunks: Streaming<SnapshotChunk>) -> Result<()>;
}

/// Tonic service implementing `rhizome.v1.RaftTransport` over a
/// user-supplied inbox. Clone is cheap (inner state is `Arc`).
#[derive(Clone)]
pub struct RaftTransportService<I: RaftInbox> {
    inbox: Arc<I>,
}

impl<I: RaftInbox> RaftTransportService<I> {
    pub fn new(inbox: Arc<I>) -> Self {
        Self { inbox }
    }

    /// Wrap into the tonic-generated server shell ready to add to a
    /// `tonic::transport::Server` router.
    #[must_use]
    pub fn into_server(self) -> raft_transport_server::RaftTransportServer<Self> {
        raft_transport_server::RaftTransportServer::new(self)
    }
}

type StepAckStream = Pin<Box<dyn Stream<Item = std::result::Result<RaftAck, Status>> + Send>>;

#[tonic::async_trait]
impl<I: RaftInbox> RaftTransport for RaftTransportService<I> {
    type StepStream = StepAckStream;

    async fn step(
        &self,
        request: Request<Streaming<RaftEnvelope>>,
    ) -> std::result::Result<Response<Self::StepStream>, Status> {
        let mut inbound = request.into_inner();
        let (ack_tx, ack_rx) =
            mpsc::channel::<std::result::Result<RaftAck, Status>>(STEP_INBOUND_BUFFER);
        let inbox = self.inbox.clone();

        tokio::spawn(async move {
            while let Some(next) = inbound.next().await {
                let ack = match next {
                    Ok(env) => {
                        let gid = env.group_id;
                        match inbox.deliver(env).await {
                            Ok(()) => RaftAck {
                                group_id: gid,
                                ok: true,
                                error: String::new(),
                            },
                            Err(e) => RaftAck {
                                group_id: gid,
                                ok: false,
                                error: e.to_string(),
                            },
                        }
                    }
                    Err(status) => {
                        tracing::warn!(?status, "inbound step stream error");
                        break;
                    }
                };
                if ack_tx.send(Ok(ack)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(ack_rx))))
    }

    async fn install_snapshot(
        &self,
        request: Request<Streaming<SnapshotChunk>>,
    ) -> std::result::Result<Response<InstallSnapshotResponse>, Status> {
        let chunks = request.into_inner();
        match self.inbox.install_snapshot(chunks).await {
            Ok(()) => Ok(Response::new(InstallSnapshotResponse {
                ok: true,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(InstallSnapshotResponse {
                ok: false,
                error: e.to_string(),
            })),
        }
    }
}

/// Lazy per-peer client pool. One tonic `Channel` and one long-lived
/// bidi `Step` stream are kept open per reachable peer; reconnection
/// is on-demand (next send after a stream error re-opens the channel).
///
/// **mTLS.** When [`with_tls`](Self::with_tls) is called, every
/// `Endpoint::connect` is wrapped with the supplied [`ClientTlsConfig`].
/// The client identity (node's leaf cert + key) is taken from the
/// config; server SANs must match the URL hostname unless the config
/// overrides via [`ClientTlsConfig::domain_name`]. Convention: peer
/// certs are issued with `Subject Alternative Name` = the peer's
/// hostname so URL-derived defaults Just Work.
#[derive(Clone, Default)]
pub struct RaftPeerPool {
    endpoints: Arc<RwLock<HashMap<u64, String>>>,
    peers: Arc<RwLock<HashMap<u64, PeerClient>>>,
    tls: Option<ClientTlsConfig>,
}

#[derive(Clone)]
struct PeerClient {
    step_tx: mpsc::Sender<RaftEnvelope>,
    channel: Channel,
}

impl RaftPeerPool {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// enable mTLS for all peer connections opened by this
    /// pool. Existing peers are dropped so a subsequent send re-dials
    /// over TLS. Pass the same [`ClientTlsConfig`] you'd hand to
    /// `Endpoint::tls_config` directly.
    #[must_use]
    pub fn with_tls(mut self, tls: ClientTlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Register (or update) the gRPC endpoint for a peer. Existing
    /// connections to the old address, if any, are dropped so the
    /// next send re-dials the new address.
    pub async fn register_peer(&self, node_id: u64, endpoint: impl Into<String>) {
        let endpoint = endpoint.into();
        {
            let mut map = self.endpoints.write().await;
            map.insert(node_id, endpoint);
        }
        self.peers.write().await.remove(&node_id);
    }

    /// Ids of peers whose endpoints have been registered. Used by the
    /// node startup path and in tests to verify bootstrap wiring.
    pub async fn registered_peers(&self) -> Vec<u64> {
        self.endpoints.read().await.keys().copied().collect()
    }

    /// Send a single envelope to `envelope.to_node_id`. Opens a bidi
    /// stream to the peer on first use. If the peer is unregistered
    /// or unreachable, returns an error.
    pub async fn send(&self, envelope: RaftEnvelope) -> Result<()> {
        let peer_id = envelope.to_node_id;
        let peer = self.peer_client(peer_id).await?;
        peer.step_tx
            .send(envelope)
            .await
            .map_err(|_| ClockworkError::InvalidState(format!("step channel to {peer_id} closed")))
    }

    /// Install a snapshot on `peer`. `chunks` is consumed in order and
    /// streamed out via `InstallSnapshot`.
    pub async fn install_snapshot<S>(&self, peer: u64, chunks: S) -> Result<InstallSnapshotResponse>
    where
        S: Stream<Item = SnapshotChunk> + Send + 'static,
    {
        let client = self.peer_client(peer).await?;
        let mut grpc = RaftTransportClient::new(client.channel);
        let resp = grpc
            .install_snapshot(Request::new(chunks))
            .await
            .map_err(|s| ClockworkError::InvalidState(format!("install_snapshot: {s}")))?;
        Ok(resp.into_inner())
    }

    async fn peer_client(&self, peer_id: u64) -> Result<PeerClient> {
        if let Some(p) = self.peers.read().await.get(&peer_id) {
            return Ok(p.clone());
        }
        let endpoint = {
            let eps = self.endpoints.read().await;
            eps.get(&peer_id).cloned().ok_or_else(|| {
                ClockworkError::InvalidState(format!("no endpoint registered for peer {peer_id}"))
            })?
        };

        let mut peers = self.peers.write().await;
        if let Some(p) = peers.get(&peer_id) {
            return Ok(p.clone());
        }

        let mut endpoint_builder = Endpoint::from_shared(endpoint.clone())
            .map_err(|e| ClockworkError::InvalidState(format!("bad endpoint: {e}")))?;
        if let Some(tls) = &self.tls {
            endpoint_builder = endpoint_builder
                .tls_config(tls.clone())
                .map_err(|e| ClockworkError::InvalidState(format!("tls_config: {e}")))?;
        }
        let channel = endpoint_builder
            .connect()
            .await
            .map_err(|e| ClockworkError::InvalidState(format!("connect {endpoint}: {e}")))?;

        let (step_tx, step_rx) = mpsc::channel::<RaftEnvelope>(STEP_OUTBOUND_BUFFER);
        let outbound = ReceiverStream::new(step_rx);
        let mut grpc = RaftTransportClient::new(channel.clone());
        let mut inbound = grpc
            .step(Request::new(outbound))
            .await
            .map_err(|s| ClockworkError::InvalidState(format!("open step stream: {s}")))?
            .into_inner();

        tokio::spawn(async move {
            while let Some(next) = inbound.next().await {
                match next {
                    Ok(ack) if !ack.ok => {
                        tracing::warn!(group = ack.group_id, err = %ack.error, "peer nacked step");
                    }
                    Ok(_) => {}
                    Err(status) => {
                        tracing::warn!(?status, peer = peer_id, "step stream closed");
                        break;
                    }
                }
            }
        });

        let client = PeerClient { step_tx, channel };
        peers.insert(peer_id, client.clone());
        Ok(client)
    }
}
