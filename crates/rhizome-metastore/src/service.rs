//! gRPC `MetastoreService` - wraps `RaftNodeHandle` +
//! `MetastoreStateMachine` + `WatchHub`.
//!
//! Propose -> `RaftNodeHandle::propose` (payload = `Cmd::encode`);
//! `Read` / `ReadPrefix` hit the local state machine, optionally
//! piggy-backing a no-op `RenewLeader` propose for linearisability
//! (the `ReadIndex` RPC follows the same pattern - see
//! `MetastoreService::read_index`). A native raft-level `ReadIndex`
//! protocol that round-trips a heartbeat without writing a log entry
//! is a perf optimisation, not a correctness gap; until benchmarks
//! show the propose-piggyback hurting read latency, the current path
//! stands.
//! Watch streams from `WatchHub::subscribe` + `history_since`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use clockwork_ferryman::node::RaftNodeHandle;
use futures::Stream;
use rhizome_proto::v1::metastore_service_server::MetastoreService as GrpcMetastoreService;
use rhizome_proto::v1::{
    command::Kind as ProtoKind, watch_event::Kind as ProtoWatchKind, Command as ProtoCommand,
    KvEntry, MetaReadRequest, MetaReadResponse, ProposeRequest, ProposeResponse, ReadIndexRequest,
    ReadIndexResponse, ReadPrefixRequest, ReadPrefixResponse, WatchEvent as ProtoWatchEvent,
    WatchRequest,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::codec::{RecentAbort, WaitSnapshot};
use crate::commands::Cmd;
use crate::state::MetastoreStateMachine;
use crate::watch::{WatchHub, WatchKind};
use crate::Metrics;

pub struct MetastoreServiceState {
    pub raft: Arc<RaftNodeHandle>,
    pub sm: Arc<MetastoreStateMachine>,
    pub watch: Arc<WatchHub>,
    pub metrics: Metrics,
    pub peer_endpoints: Vec<String>,
}

impl MetastoreServiceState {
    #[must_use]
    pub fn new(
        raft: Arc<RaftNodeHandle>,
        sm: Arc<MetastoreStateMachine>,
        watch: Arc<WatchHub>,
        metrics: Metrics,
        peer_endpoints: Vec<String>,
    ) -> Self {
        Self {
            raft,
            sm,
            watch,
            metrics,
            peer_endpoints,
        }
    }

    fn leader_hint(&self) -> Option<String> {
        if self.peer_endpoints.is_empty() {
            None
        } else {
            Some(self.peer_endpoints.join(","))
        }
    }
}

#[allow(clippy::result_large_err)] // tonic::Status is the idiomatic gRPC error
fn proto_to_cmd(p: ProtoCommand) -> Result<Cmd, Status> {
    let kind = p
        .kind
        .ok_or_else(|| Status::invalid_argument("Command.kind is required"))?;
    match kind {
        ProtoKind::PutWait(pw) => {
            let snapshot: WaitSnapshot = serde_json::from_slice(&pw.snapshot_json)
                .map_err(|e| Status::invalid_argument(format!("snapshot_json: {e}")))?;
            Ok(Cmd::PutWait {
                shard_id: pw.shard_id,
                snapshot,
            })
        }
        ProtoKind::DeleteWait(dw) => Ok(Cmd::DeleteWait {
            shard_id: dw.shard_id,
        }),
        ProtoKind::AcquireLeader(al) => Ok(Cmd::AcquireLeader {
            holder_id: al.holder_id,
            now_ms: al.now_ms,
            ttl_ms: al.ttl_ms,
        }),
        ProtoKind::RenewLeader(rl) => Ok(Cmd::RenewLeader {
            holder_id: rl.holder_id,
            now_ms: rl.now_ms,
            ttl_ms: rl.ttl_ms,
        }),
        ProtoKind::ReleaseLeader(rl) => Ok(Cmd::ReleaseLeader {
            holder_id: rl.holder_id,
        }),
        ProtoKind::RecordAbort(ra) => {
            let abort = RecentAbort {
                tx_id: ra.tx_id,
                cycle: ra.cycle,
                chosen_at_ms: ra.now_ms,
                expire_ms: ra.now_ms.saturating_add(ra.ttl_ms),
            };
            Ok(Cmd::RecordAbort { abort })
        }
    }
}

type WatchStream = Pin<Box<dyn Stream<Item = Result<ProtoWatchEvent, Status>> + Send + 'static>>;

#[async_trait]
impl GrpcMetastoreService for MetastoreServiceState {
    async fn propose(
        &self,
        req: Request<ProposeRequest>,
    ) -> Result<Response<ProposeResponse>, Status> {
        let start = Instant::now();
        let proto_cmd = req
            .into_inner()
            .cmd
            .ok_or_else(|| Status::invalid_argument("ProposeRequest.cmd is required"))?;
        let cmd = proto_to_cmd(proto_cmd)?;
        let payload = cmd.encode();

        let result_bytes = match self.raft.propose(payload).await {
            Ok(b) => b,
            Err(e) => {
                let mut status = Status::unavailable(format!("propose failed: {e}"));
                if let Some(hint) = self.leader_hint() {
                    if let Ok(v) = hint.parse() {
                        status.metadata_mut().insert("leader-hint", v);
                    }
                }
                return Err(status);
            }
        };

        #[allow(clippy::cast_possible_truncation)]
        let elapsed = start.elapsed().as_millis() as u64;
        self.metrics.observe_propose_latency(elapsed);

        Ok(Response::new(ProposeResponse {
            applied_index: self.sm.applied_index(),
            leader_hint: None,
            result: result_bytes,
        }))
    }

    async fn read(
        &self,
        req: Request<MetaReadRequest>,
    ) -> Result<Response<MetaReadResponse>, Status> {
        let inner = req.into_inner();
        if inner.linearizable {
            let _ = self
                .raft
                .propose(
                    Cmd::RenewLeader {
                        holder_id: 0,
                        now_ms: 0,
                        ttl_ms: 0,
                    }
                    .encode(),
                )
                .await
                .map_err(|e| Status::unavailable(format!("linearizable read: {e}")))?;
        }
        let entry = self.sm.read(&inner.key);
        Ok(Response::new(MetaReadResponse {
            value: entry.as_ref().map(|e| e.value.clone()),
            read_index: self.sm.applied_index(),
        }))
    }

    async fn read_prefix(
        &self,
        req: Request<ReadPrefixRequest>,
    ) -> Result<Response<ReadPrefixResponse>, Status> {
        let inner = req.into_inner();
        if inner.linearizable {
            let _ = self
                .raft
                .propose(
                    Cmd::RenewLeader {
                        holder_id: 0,
                        now_ms: 0,
                        ttl_ms: 0,
                    }
                    .encode(),
                )
                .await
                .map_err(|e| Status::unavailable(format!("linearizable read_prefix: {e}")))?;
        }
        let rows = self.sm.read_prefix(&inner.prefix);
        let entries = rows
            .into_iter()
            .map(|(key, e)| KvEntry {
                key,
                value: e.value,
                mod_index: e.mod_index,
            })
            .collect();
        Ok(Response::new(ReadPrefixResponse {
            entries,
            read_index: self.sm.applied_index(),
        }))
    }

    async fn read_index(
        &self,
        _req: Request<ReadIndexRequest>,
    ) -> Result<Response<ReadIndexResponse>, Status> {
        let _ = self
            .raft
            .propose(
                Cmd::RenewLeader {
                    holder_id: 0,
                    now_ms: 0,
                    ttl_ms: 0,
                }
                .encode(),
            )
            .await
            .map_err(|e| Status::unavailable(format!("read_index: {e}")))?;
        Ok(Response::new(ReadIndexResponse {
            read_index: self.sm.applied_index(),
            leader_hint: None,
        }))
    }

    type WatchStream = WatchStream;

    async fn watch(
        &self,
        req: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let inner = req.into_inner();
        let prefix = inner.prefix;
        let since = inner.since_index;

        let (tx, rx) = mpsc::channel::<Result<ProtoWatchEvent, Status>>(256);
        let mut bcast = self.watch.subscribe();
        let history = self.watch.history_since(since).await;
        let metrics = self.metrics.clone();
        metrics.inc_watchers();

        tokio::spawn(async move {
            for ev in history {
                if ev.key.starts_with(&prefix) {
                    observe_lag(&metrics, &ev);
                    if tx.send(Ok(to_proto(ev))).await.is_err() {
                        metrics.dec_watchers();
                        return;
                    }
                }
            }
            loop {
                match bcast.recv().await {
                    Ok(ev) if ev.key.starts_with(&prefix) => {
                        observe_lag(&metrics, &ev);
                        if tx.send(Ok(to_proto(ev))).await.is_err() {
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        let _ = tx
                            .send(Err(Status::data_loss(format!("watch lagged {n} events"))))
                            .await;
                        break;
                    }
                    Err(_) => break,
                }
            }
            metrics.dec_watchers();
        });

        let stream: WatchStream = Box::pin(ReceiverStream::new(rx));
        Ok(Response::new(stream))
    }
}

fn observe_lag(metrics: &Metrics, ev: &crate::watch::WatchEvent) {
    if ev.published_at_ms == 0 {
        return; // event not stamped (history replay or crafted in tests)
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    if now_ms >= ev.published_at_ms {
        metrics.observe_watch_lag(now_ms - ev.published_at_ms);
    }
}

fn to_proto(ev: crate::watch::WatchEvent) -> ProtoWatchEvent {
    let kind = match ev.kind {
        WatchKind::Upsert => ProtoWatchKind::Upsert,
        WatchKind::Delete => ProtoWatchKind::Delete,
        WatchKind::Expire => ProtoWatchKind::Expire,
    };
    ProtoWatchEvent {
        kind: kind as i32,
        key: ev.key,
        value: ev.value,
        mod_index: ev.mod_index,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_proto::v1::{AcquireLeader as ProtoAcquireLeader, PutWait as ProtoPutWait};

    #[test]
    fn put_wait_translates() {
        let snap = WaitSnapshot {
            shard_id: 3,
            edges: vec![],
            costs: vec![],
            reported_at_ms: 10,
            expire_ms: 100,
        };
        let p = ProtoCommand {
            kind: Some(ProtoKind::PutWait(ProtoPutWait {
                shard_id: 3,
                snapshot_json: serde_json::to_vec(&snap).unwrap(),
            })),
        };
        let cmd = proto_to_cmd(p).unwrap();
        match cmd {
            Cmd::PutWait { shard_id, snapshot } => {
                assert_eq!(shard_id, 3);
                assert_eq!(snapshot, snap);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn acquire_leader_translates() {
        let p = ProtoCommand {
            kind: Some(ProtoKind::AcquireLeader(ProtoAcquireLeader {
                holder_id: 7,
                now_ms: 100,
                ttl_ms: 3000,
            })),
        };
        let cmd = proto_to_cmd(p).unwrap();
        assert_eq!(
            cmd,
            Cmd::AcquireLeader {
                holder_id: 7,
                now_ms: 100,
                ttl_ms: 3000,
            }
        );
    }

    #[test]
    fn missing_kind_errors() {
        let p = ProtoCommand { kind: None };
        assert!(proto_to_cmd(p).is_err());
    }
}
