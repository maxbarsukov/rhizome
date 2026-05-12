//! Single raft group driver: the tokio loop that owns a `RawNode`
//! and a state machine, processes ticks/messages/proposals, persists
//! Ready output through bedrock, ships outbound messages via the
//! peer pool, and applies committed entries.
//!
//! Scope:
//! - Normal log flow: proposals, replication messages, apply.
//! - Periodic ticks driving the raft logical clock.
//! - Per-proposal context (u64 id) used to ack `propose(...).await`.
//! - V1 `ConfChange` proposals (add/remove a single voter) used by
//!   the autonomy applier to migrate replica sets. Applying a
//!   committed `EntryConfChange` persists the new `ConfState` via
//!   `BedrockRaftStorage::set_conf_state`.
//!
//! Out of scope:
//! - `ConfChangeV2` (joint consensus) - single-change v1 is enough
//!   for the current one-replica-at-a-time placement flow. Multi-step
//!   joint consensus would unlock simultaneous voter swaps; not
//!   currently needed since the autonomy engine sequences swaps.

use std::collections::HashMap;
use std::sync::Arc;

use protobuf::Message as PbMessage;
use raft::eraftpb::{ConfChange, ConfState, Entry, EntryType, Message as RaftMessage};
use raft::{RawNode, Storage as RaftStorage};
use rhizome_proto::v1::RaftEnvelope;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{self, Interval};

use crate::config::RaftConfig;
use crate::error::{ClockworkError, Result};
use crate::router::GroupRouter;
use crate::sm::StateMachine;
use crate::storage::BedrockRaftStorage;
use crate::transport::RaftPeerPool;

const PROPOSAL_CONTEXT_LEN: usize = 8;

/// A local-to-this-node proposal: the payload that will be written
/// into the raft log plus an optional one-shot to resolve with the
/// apply result.
struct Proposal {
    data: Vec<u8>,
    ack: Option<oneshot::Sender<Result<Vec<u8>>>>,
}

/// Control messages for the node loop; kept separate from
/// proposals so the loop can prioritise lifecycle events.
enum Control {
    Campaign(oneshot::Sender<Result<()>>),
    Shutdown(oneshot::Sender<()>),
    LeaderId(oneshot::Sender<u64>),
    ProposeConfChange {
        cc: ConfChange,
        ack: oneshot::Sender<Result<()>>,
    },
    Voters(oneshot::Sender<Vec<u64>>),
    CompactLog {
        retain: u64,
        ack: oneshot::Sender<Result<CompactReport>>,
    },
}

/// Outcome of a [`RaftNodeHandle::compact_log`] call.
///
/// `compacted_to_index` reports the highest log index that was
/// truncated (inclusive). `log_entries_dropped` is the count of
/// entries actually removed in this pass - `0` is a normal no-op when
/// there is nothing newly compactable (the loop ran sooner than the
/// retention window allowed, or the node has no applied entries yet).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactReport {
    pub compacted_to_index: u64,
    pub log_entries_dropped: u64,
    pub applied_index: u64,
}

/// Handle used by callers on other tasks to talk to a running node.
/// Cloneable; dropping all handles does *not* stop the loop - call
/// [`RaftNodeHandle::shutdown`] for that.
#[derive(Clone)]
pub struct RaftNodeHandle {
    prop_tx: mpsc::UnboundedSender<Proposal>,
    ctrl_tx: mpsc::UnboundedSender<Control>,
    group_id: u32,
}

impl RaftNodeHandle {
    #[must_use]
    pub fn group_id(&self) -> u32 {
        self.group_id
    }

    /// Submit `data` as a log entry. Resolves with the state
    /// machine's apply result once the entry is committed and
    /// applied on this node.
    pub async fn propose(&self, data: Vec<u8>) -> Result<Vec<u8>> {
        let (tx, rx) = oneshot::channel();
        self.prop_tx
            .send(Proposal {
                data,
                ack: Some(tx),
            })
            .map_err(|_| ClockworkError::InvalidState("node loop stopped".into()))?;
        rx.await
            .map_err(|_| ClockworkError::InvalidState("proposal dropped".into()))?
    }

    /// Force this node to start a leader election immediately. Used
    /// for tests and for prompt bootstrap on single-node clusters.
    pub async fn campaign(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.ctrl_tx
            .send(Control::Campaign(tx))
            .map_err(|_| ClockworkError::InvalidState("node loop stopped".into()))?;
        rx.await
            .map_err(|_| ClockworkError::InvalidState("campaign dropped".into()))?
    }

    /// Ask the node loop to stop and wait for it to flush.
    pub async fn shutdown(&self) {
        let (tx, rx) = oneshot::channel();
        if self.ctrl_tx.send(Control::Shutdown(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    /// Current leader id as known to this node. `0` means the node
    /// has not yet learned of a leader (either the election is in
    /// flight or the node is isolated). Useful for tests that need
    /// to wait for convergence before proposing.
    pub async fn leader_id(&self) -> Result<u64> {
        let (tx, rx) = oneshot::channel();
        self.ctrl_tx
            .send(Control::LeaderId(tx))
            .map_err(|_| ClockworkError::InvalidState("node loop stopped".into()))?;
        rx.await
            .map_err(|_| ClockworkError::InvalidState("leader_id dropped".into()))
    }

    /// Propose a raft-rs `ConfChange` (v1 - single add/remove). Only
    /// the leader should call this; followers get `ProposalDropped`.
    /// Resolves once the conf change has been committed and applied
    /// locally, at which point [`RaftNodeHandle::voters`] will reflect
    /// the new membership.
    pub async fn propose_conf_change(&self, cc: ConfChange) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.ctrl_tx
            .send(Control::ProposeConfChange { cc, ack: tx })
            .map_err(|_| ClockworkError::InvalidState("node loop stopped".into()))?;
        rx.await
            .map_err(|_| ClockworkError::InvalidState("conf change dropped".into()))?
    }

    /// Current voter set as reflected in the locally-stored
    /// `ConfState`. Used by the autonomy applier to decide whether a
    /// `ShardEntry` diff still needs a `ConfChange`.
    pub async fn voters(&self) -> Result<Vec<u64>> {
        let (tx, rx) = oneshot::channel();
        self.ctrl_tx
            .send(Control::Voters(tx))
            .map_err(|_| ClockworkError::InvalidState("node loop stopped".into()))?;
        rx.await
            .map_err(|_| ClockworkError::InvalidState("voters dropped".into()))
    }

    /// Truncate the persisted log up to `applied_index - retain`. The
    /// node loop is the source of truth for `applied_index`, which is
    /// why the call is funneled through the control channel rather
    /// than reaching directly at `BedrockRaftStorage::compact`. The
    /// returned [`CompactReport`] reports how much was dropped - `0`
    /// when the retention window is wider than the current log tail.
    ///
    /// **Single-node scope:** the caller-provided
    /// [`StateMachine::snapshot`] result is *not* installed by this
    /// path - only log entries are dropped. Multi-voter clusters need
    /// a real snapshot/restore implementation before compaction is
    /// safe (a follower that fell behind would otherwise have no way
    /// to catch up). For the single-shard `rhizome-node` topology
    /// this is sufficient and matches `BedrockStateMachine::snapshot`'s
    /// current stub status.
    pub async fn compact_log(&self, retain: u64) -> Result<CompactReport> {
        let (tx, rx) = oneshot::channel();
        self.ctrl_tx
            .send(Control::CompactLog { retain, ack: tx })
            .map_err(|_| ClockworkError::InvalidState("node loop stopped".into()))?;
        rx.await
            .map_err(|_| ClockworkError::InvalidState("compact_log dropped".into()))?
    }
}

/// Wires a single raft group: owns the `RawNode`, drains inbound
/// messages + proposals, and applies committed entries to the state
/// machine.
pub struct RaftNode<S: StateMachine> {
    config: RaftConfig,
    raw_node: RawNode<BedrockRaftStorage>,
    storage: BedrockRaftStorage,
    sm: S,
    applied: u64,

    msg_rx: mpsc::UnboundedReceiver<RaftMessage>,
    prop_rx: mpsc::UnboundedReceiver<Proposal>,
    ctrl_rx: mpsc::UnboundedReceiver<Control>,
    tick: Interval,

    peer_pool: RaftPeerPool,
    pending: HashMap<u64, oneshot::Sender<Result<Vec<u8>>>>,
    pending_conf: HashMap<u64, oneshot::Sender<Result<()>>>,
    next_proposal_id: u64,
}

impl<S: StateMachine> RaftNode<S> {
    /// Build a new node, bootstrapping the initial conf state on the
    /// given storage if none is present yet. Returns the node + a
    /// handle the router will keep for inbound envelope delivery.
    pub async fn spawn(
        config: RaftConfig,
        storage: BedrockRaftStorage,
        sm: S,
        peer_pool: RaftPeerPool,
        router: Arc<GroupRouter>,
    ) -> Result<RaftNodeHandle> {
        let initial = storage.initial_state().map_err(ClockworkError::Raft)?;
        if initial.conf_state.voters.is_empty() {
            let mut cs = ConfState::new();
            cs.set_voters(config.peers.clone());
            storage.set_conf_state(&cs)?;
        }

        let applied = storage
            .initial_state()
            .map_err(ClockworkError::Raft)?
            .hard_state
            .get_commit();
        let raft_cfg = config.to_raft(applied);
        let raw_node = RawNode::with_default_logger(&raft_cfg, storage.clone())
            .map_err(ClockworkError::Raft)?;

        let (msg_tx, msg_rx) = mpsc::unbounded_channel();
        let (prop_tx, prop_rx) = mpsc::unbounded_channel();
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();

        router.register(u64::from(config.group_id), msg_tx).await;

        let tick = time::interval(config.tick_interval);
        let group_id = config.group_id;

        let node = RaftNode {
            config,
            raw_node,
            storage,
            sm,
            applied,
            msg_rx,
            prop_rx,
            ctrl_rx,
            tick,
            peer_pool,
            pending: HashMap::new(),
            pending_conf: HashMap::new(),
            next_proposal_id: 1,
        };

        tokio::spawn(async move {
            if let Err(e) = node.run().await {
                tracing::error!(%e, "raft node loop exited with error");
            }
        });

        Ok(RaftNodeHandle {
            prop_tx,
            ctrl_tx,
            group_id,
        })
    }

    async fn run(mut self) -> Result<()> {
        loop {
            tokio::select! {
                _ = self.tick.tick() => {
                    self.raw_node.tick();
                }
                Some(msg) = self.msg_rx.recv() => {
                    if let Err(e) = self.raw_node.step(msg) {
                        tracing::warn!(%e, "step rejected");
                    }
                }
                Some(prop) = self.prop_rx.recv() => {
                    self.handle_proposal(prop);
                }
                Some(ctrl) = self.ctrl_rx.recv() => {
                    match ctrl {
                        Control::Campaign(ack) => {
                            let r = self.raw_node.campaign().map_err(ClockworkError::Raft);
                            let _ = ack.send(r);
                        }
                        Control::Shutdown(ack) => {
                            let _ = ack.send(());
                            return Ok(());
                        }
                        Control::LeaderId(ack) => {
                            let _ = ack.send(self.raw_node.raft.leader_id);
                        }
                        Control::ProposeConfChange { cc, ack } => {
                            self.handle_conf_change_proposal(cc, ack);
                        }
                        Control::Voters(ack) => {
                            let voters = self
                                .storage
                                .initial_state()
                                .map(|s| s.conf_state.voters)
                                .unwrap_or_default();
                            let _ = ack.send(voters);
                        }
                        Control::CompactLog { retain, ack } => {
                            let _ = ack.send(self.handle_compact_log(retain));
                        }
                    }
                }
            }

            if self.raw_node.has_ready() {
                self.process_ready().await?;
            }
        }
    }

    fn handle_proposal(&mut self, prop: Proposal) {
        let id = self.next_proposal_id;
        self.next_proposal_id = self.next_proposal_id.wrapping_add(1);
        let context = id.to_le_bytes().to_vec();

        match self.raw_node.propose(context, prop.data) {
            Ok(()) => {
                if let Some(ack) = prop.ack {
                    self.pending.insert(id, ack);
                }
            }
            Err(e) => {
                if let Some(ack) = prop.ack {
                    let _ = ack.send(Err(ClockworkError::Raft(e)));
                }
            }
        }
    }

    /// Drop log entries up to `self.applied - retain` (saturating at
    /// 0). Returns the new truncation index, the number of entries
    /// dropped this pass, and the applied index used as anchor -
    /// useful for both metrics and debug logging.
    fn handle_compact_log(&mut self, retain: u64) -> Result<CompactReport> {
        let applied = self.applied;
        let target = applied.saturating_sub(retain);
        // first_index() reports `truncated.index + 1`; nothing to do
        // when the retention window already covers the whole log tail.
        let first_before = self.storage.first_index().map_err(ClockworkError::Raft)?;
        if target == 0 || target < first_before {
            return Ok(CompactReport {
                compacted_to_index: first_before.saturating_sub(1),
                log_entries_dropped: 0,
                applied_index: applied,
            });
        }
        self.storage.compact(target)?;
        let first_after = self.storage.first_index().map_err(ClockworkError::Raft)?;
        let dropped = first_after.saturating_sub(first_before);
        Ok(CompactReport {
            compacted_to_index: target,
            log_entries_dropped: dropped,
            applied_index: applied,
        })
    }

    fn handle_conf_change_proposal(&mut self, cc: ConfChange, ack: oneshot::Sender<Result<()>>) {
        let id = self.next_proposal_id;
        self.next_proposal_id = self.next_proposal_id.wrapping_add(1);
        let context = id.to_le_bytes().to_vec();

        match self.raw_node.propose_conf_change(context, cc) {
            Ok(()) => {
                self.pending_conf.insert(id, ack);
            }
            Err(e) => {
                let _ = ack.send(Err(ClockworkError::Raft(e)));
            }
        }
    }

    async fn process_ready(&mut self) -> Result<()> {
        let mut ready = self.raw_node.ready();

        // Persist unstable entries first - messages that depend on
        // them must only go out after durability.
        if !ready.entries().is_empty() {
            self.storage.append(ready.entries())?;
        }
        if let Some(hs) = ready.hs() {
            self.storage.set_hard_state(hs)?;
        }
        if !ready.snapshot().is_empty() {
            self.storage.apply_snapshot(ready.snapshot())?;
            // After an install, the state machine must be rebuilt
            // from the snapshot payload before we apply anything.
            self.sm.restore(ready.snapshot().get_data())?;
            self.applied = ready.snapshot().get_metadata().get_index();
        }

        // Messages that can go out before persistence (leader-only
        // optimisation) are in `messages`; the rest are queued in
        // `persisted_messages` and must wait until we've durably
        // written entries + hs above - which we just did.
        let self_id = self.config.id;
        let group_id = self.config.group_id;
        let pool = self.peer_pool.clone();
        for msg in ready.take_messages() {
            dispatch_message(&pool, self_id, group_id, msg).await;
        }
        for msg in ready.take_persisted_messages() {
            dispatch_message(&pool, self_id, group_id, msg).await;
        }

        self.apply_committed(ready.take_committed_entries())?;

        let mut light = self.raw_node.advance(ready);
        if let Some(commit) = light.commit_index() {
            let mut hs = self.storage.initial_state()?.hard_state;
            hs.set_commit(commit);
            self.storage.set_hard_state(&hs)?;
        }
        for msg in light.take_messages() {
            dispatch_message(&pool, self_id, group_id, msg).await;
        }
        self.apply_committed(light.take_committed_entries())?;
        self.raw_node.advance_apply_to(self.applied);
        Ok(())
    }

    fn apply_committed(&mut self, entries: Vec<Entry>) -> Result<()> {
        for entry in entries {
            let index = entry.get_index();
            if entry.data.is_empty() {
                // Empty entry - typically a no-op committed by a new
                // leader on step-up. Still counts toward applied.
                self.applied = index;
                continue;
            }
            match entry.get_entry_type() {
                EntryType::EntryNormal => {
                    let proposal_id = proposal_id_from_context(entry.get_context());
                    let ack_slot = proposal_id.and_then(|id| self.pending.remove(&id));
                    match self.sm.apply(&entry.data) {
                        Ok(out) => {
                            if let Some(ack) = ack_slot {
                                let _ = ack.send(Ok(out));
                            }
                        }
                        Err(e) => {
                            // If there's a local proposer, hand them
                            // the error and keep going. No proposer
                            // means this entry came from another
                            // node, so a state-machine failure is
                            // nondeterministic divergence - fail the
                            // loop so the operator notices.
                            if let Some(ack) = ack_slot {
                                let _ = ack.send(Err(ClockworkError::InvalidState(e.to_string())));
                            } else {
                                return Err(e);
                            }
                        }
                    }
                    self.applied = index;
                }
                EntryType::EntryConfChange => {
                    let cc = <ConfChange as PbMessage>::parse_from_bytes(entry.get_data())
                        .map_err(|e| {
                            ClockworkError::InvalidState(format!("decode conf change: {e}"))
                        })?;
                    let new_state = self
                        .raw_node
                        .apply_conf_change(&cc)
                        .map_err(ClockworkError::Raft)?;
                    self.storage.set_conf_state(&new_state)?;
                    tracing::info!(
                        index,
                        voters = ?new_state.voters,
                        change_type = ?cc.get_change_type(),
                        node_id = cc.node_id,
                        "conf change applied"
                    );
                    let proposal_id = proposal_id_from_context(entry.get_context());
                    if let Some(ack) = proposal_id.and_then(|id| self.pending_conf.remove(&id)) {
                        let _ = ack.send(Ok(()));
                    }
                    self.applied = index;
                }
                EntryType::EntryConfChangeV2 => {
                    // V2 (joint-consensus) conf changes are not
                    // emitted on the current write path; we sequence
                    // single-voter changes through ConfChange v1.
                    // V2 entries can still arrive during log replay
                    // from a cluster that used them - log and skip
                    // rather than crash.
                    tracing::warn!(
                        index,
                        "ignoring EntryConfChangeV2 (joint consensus not used)"
                    );
                    self.applied = index;
                }
            }
        }
        Ok(())
    }
}

async fn dispatch_message(pool: &RaftPeerPool, self_id: u64, group_id: u32, msg: RaftMessage) {
    let to = msg.get_to();
    if to == self_id {
        tracing::debug!("skip self-send");
        return;
    }
    let bytes = match msg.write_to_bytes() {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(%e, "encode raft msg");
            return;
        }
    };
    let env = RaftEnvelope {
        group_id: u64::from(group_id),
        from_node_id: self_id,
        to_node_id: to,
        raft_message: bytes,
    };
    if let Err(e) = pool.send(env).await {
        // Raft tolerates dropped messages - we rely on retries
        // and heartbeats to recover. Surface as warn so operators
        // see sustained loss without failing the loop.
        tracing::warn!(%e, peer = to, "send raft msg");
    }
}

/// Decode an entry's `context` back into the proposal id we
/// registered. Anything not matching our LE-u64 format is treated
/// as "no local ack expected" (e.g. a replay from snapshot, or a
/// proposal that originated on another node).
fn proposal_id_from_context(ctx: &[u8]) -> Option<u64> {
    if ctx.len() != PROPOSAL_CONTEXT_LEN {
        return None;
    }
    let mut buf = [0u8; PROPOSAL_CONTEXT_LEN];
    buf.copy_from_slice(ctx);
    Some(u64::from_le_bytes(buf))
}
