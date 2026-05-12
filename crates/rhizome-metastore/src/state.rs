//! `MetastoreStateMachine` - the prefix-scan KV store backing the
//! metastore raft group's replicated state.
//!
//! Invariants:
//! * `apply` is called in log-index order; `mod_index` on every
//!   written entry equals the raft log index of the applying command.
//! * TTL sweep is deterministic: every `apply` walks the map and
//!   removes entries whose `expire_ms <= now_ms_floor`, where
//!   `now_ms_floor` is the *maximum of all `now_ms` hints ever seen*
//!   (not the local wall clock). This keeps replicas converged.
//! * `snapshot`/`restore` encode the full `HashMap` + `now_ms_floor`
//!   + `applied_index` as one JSON blob.
//!
//! ### `applied_index` bookkeeping
//! The `clockwork_ferryman::sm::StateMachine` trait passes only the
//! raw entry bytes (`apply(&mut self, entry: &[u8])`) - no index
//! parameter. `applied_index` is therefore maintained as a monotone
//! counter inside `InnerState` and incremented on every successful
//! `apply` call.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use clockwork_ferryman::error::ClockworkError;
use clockwork_ferryman::sm::StateMachine;
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;

use crate::codec::{abort_key, wait_key, LeaderLease, PREFIX_LEADER};
use crate::commands::{Cmd, CmdResult};
use crate::watch::{WatchEvent, WatchHub, WatchKind};
use crate::Metrics;

// ------------------------------------------------------------------------------
// Public types

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub value: Vec<u8>,
    pub expire_ms: Option<u64>,
    pub mod_index: u64,
}

// ------------------------------------------------------------------------------
// Snapshot payload (internal)

#[derive(Serialize, Deserialize)]
struct SnapshotPayload {
    entries: HashMap<String, Entry>,
    now_ms_floor: u64,
    applied_index: u64,
}

// ------------------------------------------------------------------------------
// Inner state (behind the Mutex)

struct InnerState {
    map: HashMap<String, Entry>,
    /// Monotone maximum of all `now_ms` hints ever seen in applied
    /// commands. Drives deterministic TTL sweep.
    now_ms_floor: u64,
    /// Auto-incremented counter: starts at 0, bumped on every `apply`.
    /// Mirrors the raft log index when commands are applied in order.
    applied_index: u64,
}

// ------------------------------------------------------------------------------
// MetastoreStateMachine

pub struct MetastoreStateMachine {
    state: Arc<Mutex<InnerState>>,
    watch: Arc<WatchHub>,
    metrics: Metrics,
}

impl MetastoreStateMachine {
    #[must_use]
    pub fn new(watch: Arc<WatchHub>, metrics: Metrics) -> Self {
        Self {
            state: Arc::new(Mutex::new(InnerState {
                map: HashMap::new(),
                now_ms_floor: 0,
                applied_index: 0,
            })),
            watch,
            metrics,
        }
    }

    /// Read a single key, honouring TTL (returns `None` if expired).
    #[must_use]
    pub fn read(&self, key: &str) -> Option<Entry> {
        let st = self.state.lock().unwrap();
        let entry = st.map.get(key)?;
        if let Some(exp) = entry.expire_ms {
            if exp <= st.now_ms_floor {
                return None;
            }
        }
        Some(entry.clone())
    }

    #[must_use]
    pub fn read_prefix(&self, prefix: &str) -> Vec<(String, Entry)> {
        let st = self.state.lock().unwrap();
        st.map
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .filter(|(_, e)| e.expire_ms.is_none_or(|exp| exp > st.now_ms_floor))
            .map(|(k, e)| (k.clone(), e.clone()))
            .collect()
    }

    #[must_use]
    pub fn applied_index(&self) -> u64 {
        self.state.lock().unwrap().applied_index
    }

    /// Fetch the current leader lease (honours TTL).
    #[must_use]
    pub fn current_lease(&self) -> Option<LeaderLease> {
        let raw = self.read(PREFIX_LEADER)?;
        serde_json::from_slice(&raw.value).ok()
    }

    // -- private helpers -------------------------------------------------------

    /// Remove all entries whose `expire_ms <= now_ms_floor` and emit
    /// `WatchKind::Expire` events. Called inside the locked section.
    fn sweep_expired(inner: &mut InnerState, watch: &WatchHub) {
        let mut expired = Vec::new();
        inner.map.retain(|k, e| {
            if let Some(exp) = e.expire_ms {
                if exp <= inner.now_ms_floor {
                    expired.push((k.clone(), e.mod_index));
                    return false;
                }
            }
            true
        });
        for (k, mod_index) in expired {
            let ev = WatchEvent {
                key: k,
                value: None,
                mod_index,
                kind: WatchKind::Expire,
                published_at_ms: 0,
            };
            // Best-effort publish - from a sync context we can't await,
            // so we hop onto the tokio runtime if one is running.
            if let Ok(handle) = Handle::try_current() {
                let w = Arc::new(watch.clone_hub());
                handle.spawn(async move { w.publish(ev).await });
            }
        }
    }

    /// Core apply logic. `index` is the monotone counter maintained by
    /// `InnerState::applied_index`; it plays the role of the raft log
    /// index for `mod_index` bookkeeping on every `Entry`.
    #[allow(clippy::too_many_lines)]
    fn apply_cmd(&self, index: u64, cmd: Cmd) -> CmdResult {
        let mut st = self.state.lock().unwrap();
        st.applied_index = index;

        // Advance the deterministic clock floor from the command's
        // `now_ms` hint (if any). This ensures all replicas agree on
        // the TTL-sweep wall-time even if their hosts disagree.
        let now_hint = match &cmd {
            Cmd::AcquireLeader { now_ms, .. } | Cmd::RenewLeader { now_ms, .. } => Some(*now_ms),
            Cmd::RecordAbort { abort } => Some(abort.chosen_at_ms),
            Cmd::PutWait { snapshot, .. } => Some(snapshot.reported_at_ms),
            _ => None,
        };
        if let Some(nm) = now_hint {
            if nm > st.now_ms_floor {
                st.now_ms_floor = nm;
            }
        }

        // Run TTL sweep before checking pre-conditions so that an
        // expired lease doesn't block AcquireLeader.
        Self::sweep_expired(&mut st, &self.watch);

        // Pre-condition check.
        let current_lease = st
            .map
            .get(PREFIX_LEADER)
            .and_then(|e| serde_json::from_slice::<LeaderLease>(&e.value).ok());
        if let Err(e) = cmd.check(current_lease.as_ref(), st.now_ms_floor) {
            return CmdResult::Rejected(e);
        }

        let mut events = Vec::<WatchEvent>::new();

        let result = match cmd {
            Cmd::PutWait { shard_id, snapshot } => {
                let key = wait_key(shard_id);
                let entry = Entry {
                    value: serde_json::to_vec(&snapshot).expect("WaitSnapshot encodes"),
                    expire_ms: Some(snapshot.expire_ms),
                    mod_index: index,
                };
                events.push(WatchEvent {
                    key: key.clone(),
                    value: Some(entry.value.clone()),
                    mod_index: index,
                    kind: WatchKind::Upsert,
                    published_at_ms: 0,
                });
                st.map.insert(key, entry);
                CmdResult::Ok
            }
            Cmd::DeleteWait { shard_id } => {
                let key = wait_key(shard_id);
                if st.map.remove(&key).is_some() {
                    events.push(WatchEvent {
                        key,
                        value: None,
                        mod_index: index,
                        kind: WatchKind::Delete,
                        published_at_ms: 0,
                    });
                }
                CmdResult::Ok
            }
            Cmd::AcquireLeader {
                holder_id,
                now_ms,
                ttl_ms,
            }
            | Cmd::RenewLeader {
                holder_id,
                now_ms,
                ttl_ms,
            } => {
                let lease = LeaderLease {
                    holder_id,
                    expire_ms: now_ms.saturating_add(ttl_ms),
                };
                let entry = Entry {
                    value: serde_json::to_vec(&lease).expect("lease encodes"),
                    expire_ms: Some(lease.expire_ms),
                    mod_index: index,
                };
                events.push(WatchEvent {
                    key: PREFIX_LEADER.into(),
                    value: Some(entry.value.clone()),
                    mod_index: index,
                    kind: WatchKind::Upsert,
                    published_at_ms: 0,
                });
                st.map.insert(PREFIX_LEADER.into(), entry);
                CmdResult::LeaderAcquired { lease }
            }
            Cmd::ReleaseLeader { holder_id: _ } => {
                if st.map.remove(PREFIX_LEADER).is_some() {
                    events.push(WatchEvent {
                        key: PREFIX_LEADER.into(),
                        value: None,
                        mod_index: index,
                        kind: WatchKind::Delete,
                        published_at_ms: 0,
                    });
                }
                CmdResult::Ok
            }
            Cmd::RecordAbort { abort } => {
                let key = abort_key(abort.tx_id);
                let entry = Entry {
                    value: serde_json::to_vec(&abort).expect("abort encodes"),
                    expire_ms: Some(abort.expire_ms),
                    mod_index: index,
                };
                events.push(WatchEvent {
                    key: key.clone(),
                    value: Some(entry.value.clone()),
                    mod_index: index,
                    kind: WatchKind::Upsert,
                    published_at_ms: 0,
                });
                st.map.insert(key, entry);
                CmdResult::Ok
            }
        };

        self.metrics.set_applied_index(index);
        drop(st);

        // Publish outside the lock so watch subscribers don't
        // serialise with proposers.
        let watch = Arc::clone(&self.watch);
        if let Ok(handle) = Handle::try_current() {
            handle.spawn(async move {
                for ev in events {
                    watch.publish(ev).await;
                }
            });
        }

        result
    }
}

// ------------------------------------------------------------------------------
// StateMachine impl
//
// `clockwork_ferryman::sm::StateMachine::apply` has signature
// `fn apply(&mut self, entry: &[u8]) -> Result<Vec<u8>>` - no `index`
// parameter. `applied_index` is maintained as a monotone counter
// inside `InnerState` and incremented on every call.

impl MetastoreStateMachine {
    /// `&self` variants of the state-machine methods - used by the
    /// [`SharedSm`] newtype so the service layer and the raft node
    /// can both hold an `Arc<MetastoreStateMachine>` and still drive
    /// `apply` through interior mutability.
    pub fn apply_shared(&self, data: &[u8]) -> clockwork_ferryman::Result<Vec<u8>> {
        let cmd = Cmd::decode(data)
            .map_err(|e| ClockworkError::InvalidState(format!("bad Cmd JSON: {e}")))?;
        let index = {
            let st = self.state.lock().unwrap();
            st.applied_index + 1
        };
        Ok(self.apply_cmd(index, cmd).encode())
    }

    pub fn snapshot_shared(&self) -> clockwork_ferryman::Result<Vec<u8>> {
        let st = self.state.lock().unwrap();
        let payload = SnapshotPayload {
            entries: st.map.clone(),
            now_ms_floor: st.now_ms_floor,
            applied_index: st.applied_index,
        };
        serde_json::to_vec(&payload)
            .map_err(|e| ClockworkError::InvalidState(format!("snapshot encode: {e}")))
    }

    pub fn restore_shared(&self, data: &[u8]) -> clockwork_ferryman::Result<()> {
        let payload: SnapshotPayload = serde_json::from_slice(data)
            .map_err(|e| ClockworkError::InvalidState(format!("snapshot decode: {e}")))?;
        let mut st = self.state.lock().unwrap();
        st.map = payload.entries;
        st.now_ms_floor = payload.now_ms_floor;
        st.applied_index = payload.applied_index;
        self.metrics.set_applied_index(payload.applied_index);
        Ok(())
    }
}

impl StateMachine for MetastoreStateMachine {
    fn apply(&mut self, data: &[u8]) -> clockwork_ferryman::Result<Vec<u8>> {
        self.apply_shared(data)
    }

    fn snapshot(&self) -> clockwork_ferryman::Result<Vec<u8>> {
        self.snapshot_shared()
    }

    fn restore(&mut self, data: &[u8]) -> clockwork_ferryman::Result<()> {
        self.restore_shared(data)
    }
}

/// Shareable wrapper so the service layer and the raft node can
/// both reach the same `MetastoreStateMachine` behind an `Arc`. The
/// raft node takes `SharedSm` by value (satisfying `StateMachine:
/// Send + 'static`); `apply` forwards to the underlying
/// `MetastoreStateMachine`'s interior-mutable path.
#[derive(Clone)]
pub struct SharedSm(pub Arc<MetastoreStateMachine>);

impl StateMachine for SharedSm {
    fn apply(&mut self, entry: &[u8]) -> clockwork_ferryman::Result<Vec<u8>> {
        self.0.apply_shared(entry)
    }

    fn snapshot(&self) -> clockwork_ferryman::Result<Vec<u8>> {
        self.0.snapshot_shared()
    }

    fn restore(&mut self, data: &[u8]) -> clockwork_ferryman::Result<()> {
        self.0.restore_shared(data)
    }
}

// ------------------------------------------------------------------------------
// Unit tests

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{abort_key, wait_key, RecentAbort, WaitEdge, WaitSnapshot};

    fn sm() -> MetastoreStateMachine {
        MetastoreStateMachine::new(Arc::new(WatchHub::default()), Metrics::new())
    }

    #[test]
    fn put_wait_upserts_and_reads_back() {
        let mut m = sm();
        let snap = WaitSnapshot {
            shard_id: 0,
            edges: vec![WaitEdge {
                waiter: 1,
                holder: 2,
                lock_key_hex: "00".into(),
            }],
            costs: vec![],
            reported_at_ms: 100,
            expire_ms: 500,
        };
        let bytes = Cmd::PutWait {
            shard_id: 0,
            snapshot: snap.clone(),
        }
        .encode();
        let out = m.apply(&bytes).unwrap();
        assert!(matches!(CmdResult::decode(&out).unwrap(), CmdResult::Ok));

        let got = m.read(&wait_key(0)).expect("entry exists");
        let back: WaitSnapshot = serde_json::from_slice(&got.value).unwrap();
        assert_eq!(back, snap);
        assert_eq!(got.mod_index, 1);
    }

    #[test]
    fn ttl_expires_after_now_floor_advances() {
        let mut m = sm();
        let snap = WaitSnapshot {
            shard_id: 0,
            edges: vec![],
            costs: vec![],
            reported_at_ms: 100,
            expire_ms: 500,
        };
        m.apply(
            &Cmd::PutWait {
                shard_id: 0,
                snapshot: snap,
            }
            .encode(),
        )
        .unwrap();
        assert!(m.read(&wait_key(0)).is_some());

        // Advance clock past expiry via another command's now_ms.
        let lease_cmd = Cmd::AcquireLeader {
            holder_id: 1,
            now_ms: 600,
            ttl_ms: 1000,
        };
        m.apply(&lease_cmd.encode()).unwrap();

        assert!(
            m.read(&wait_key(0)).is_none(),
            "snapshot should have expired"
        );
    }

    #[test]
    fn leader_cas_blocks_other_holder() {
        let mut m = sm();
        m.apply(
            &Cmd::AcquireLeader {
                holder_id: 1,
                now_ms: 100,
                ttl_ms: 1000,
            }
            .encode(),
        )
        .unwrap();
        let out = m
            .apply(
                &Cmd::AcquireLeader {
                    holder_id: 2,
                    now_ms: 200,
                    ttl_ms: 1000,
                }
                .encode(),
            )
            .unwrap();
        let res = CmdResult::decode(&out).unwrap();
        assert!(
            matches!(
                res,
                CmdResult::Rejected(crate::commands::CmdError::LeaseHeldByOther {
                    current_holder: 1,
                    caller: 2
                })
            ),
            "unexpected result: {res:?}"
        );
    }

    #[test]
    fn leader_same_holder_reacquire_is_ok() {
        let mut m = sm();
        m.apply(
            &Cmd::AcquireLeader {
                holder_id: 1,
                now_ms: 100,
                ttl_ms: 1000,
            }
            .encode(),
        )
        .unwrap();
        let out = m
            .apply(
                &Cmd::AcquireLeader {
                    holder_id: 1,
                    now_ms: 200,
                    ttl_ms: 1000,
                }
                .encode(),
            )
            .unwrap();
        let res = CmdResult::decode(&out).unwrap();
        assert!(matches!(res, CmdResult::LeaderAcquired { .. }));
    }

    #[test]
    fn renew_extends_expire() {
        let mut m = sm();
        m.apply(
            &Cmd::AcquireLeader {
                holder_id: 1,
                now_ms: 100,
                ttl_ms: 1000,
            }
            .encode(),
        )
        .unwrap();
        let lease1 = m.current_lease().unwrap();
        assert_eq!(lease1.expire_ms, 1_100);

        m.apply(
            &Cmd::RenewLeader {
                holder_id: 1,
                now_ms: 500,
                ttl_ms: 1000,
            }
            .encode(),
        )
        .unwrap();
        let lease2 = m.current_lease().unwrap();
        assert_eq!(lease2.expire_ms, 1_500);
    }

    #[test]
    fn release_removes_lease() {
        let mut m = sm();
        m.apply(
            &Cmd::AcquireLeader {
                holder_id: 1,
                now_ms: 100,
                ttl_ms: 1000,
            }
            .encode(),
        )
        .unwrap();
        m.apply(&Cmd::ReleaseLeader { holder_id: 1 }.encode())
            .unwrap();
        assert!(m.current_lease().is_none());
    }

    #[test]
    fn snapshot_restore_preserves_state() {
        let mut m1 = sm();
        m1.apply(
            &Cmd::AcquireLeader {
                holder_id: 1,
                now_ms: 100,
                ttl_ms: 1000,
            }
            .encode(),
        )
        .unwrap();
        m1.apply(
            &Cmd::RecordAbort {
                abort: RecentAbort {
                    tx_id: 42,
                    cycle: vec![42, 43, 42],
                    chosen_at_ms: 200,
                    expire_ms: 5_200,
                },
            }
            .encode(),
        )
        .unwrap();

        let snap = m1.snapshot().unwrap();

        let mut m2 = sm();
        m2.restore(&snap).unwrap();

        assert_eq!(m1.applied_index(), m2.applied_index());
        assert_eq!(m1.current_lease(), m2.current_lease());
        let k = abort_key(42);
        assert_eq!(m1.read(&k).unwrap().value, m2.read(&k).unwrap().value);
    }

    #[tokio::test]
    async fn watch_receives_upsert() {
        let hub = Arc::new(WatchHub::default());
        let mut rx = hub.subscribe();
        let mut m = MetastoreStateMachine::new(hub, Metrics::new());

        let snap = WaitSnapshot {
            shard_id: 7,
            edges: vec![],
            costs: vec![],
            reported_at_ms: 100,
            expire_ms: 500,
        };
        m.apply(
            &Cmd::PutWait {
                shard_id: 7,
                snapshot: snap,
            }
            .encode(),
        )
        .unwrap();

        // publish is spawned; give it a tick.
        tokio::task::yield_now().await;
        let ev = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("event arrived")
            .expect("channel ok");
        assert_eq!(ev.key, wait_key(7));
        assert_eq!(ev.mod_index, 1);
        assert_eq!(ev.kind, WatchKind::Upsert);
    }
}
