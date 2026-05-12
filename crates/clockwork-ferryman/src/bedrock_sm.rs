//! `BedrockStateMachine`: bridges committed raft entries into
//! `bedrock` graph mutations.
//!
//! Each committed entry carries a prost-encoded `WriteCommand`. The
//! state machine decodes it, pushes every op into a single
//! `GraphBatch`, and atomically applies the batch against the engine.
//! Apply is deterministic - equivalent replicas, given the same
//! entries in the same order, end up with byte-identical `RocksDB` SSTs.
//!
//! ## Idempotency
//!
//! When `WriteCommand.idempotency_key` is non-empty, the apply path
//! first calls `BedrockEngine::claim_idempotency` with the
//! proposer-stamped `now_ms` / `expires_ms`. A *fresh* claim runs the
//! ops; an *already-claimed* one short-circuits and returns success
//! without touching MVCC, so retries from a flaky client become no-ops
//! instead of duplicate writes. Keys + timestamps live inside the
//! replicated `WriteCommand`, so every follower sees the same outcome
//! even when the leader has rotated since the original propose.
//!
//! The apply result handed back to the proposer is empty on success.
//! Higher layers that need to surface identifiers (e.g. a freshly
//! generated vertex id) should stamp them into the command before it
//! is proposed, not recover them from the apply echo.
//!
//! Snapshot and restore are stubbed here: real implementations land
//! with Commit 5, which wraps `RocksDB::create_checkpoint` into a
//! streamable bundle and uses `open_as_secondary` + ingest on the
//! receiver side. Until then, leaving them empty keeps the node
//! loop wired end-to-end without pretending to support log compaction.

use std::sync::Arc;

use std::time::Duration;

use bedrock::idempotency::ClaimResult;
use bedrock::BedrockEngine;
use prost::Message;
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{op::Kind, RestoreEdgeResponse, RestoreVertexResponse, WriteCommand};

use crate::error::{ClockworkError, Result};
use crate::sm::StateMachine;

/// Observer fired on every `claim_idempotency` outcome inside
/// [`BedrockStateMachine::apply`]. Lets `rhizome-node` bump the
/// per-outcome metric without the SM crate needing to depend on
/// `prometheus-client`. The implementation must be cheap - it runs
/// on the apply hot path, single-threaded per group.
pub type IdempotencyObserver = Arc<dyn Fn(&ClaimResult) + Send + Sync>;

#[derive(Clone)]
pub struct BedrockStateMachine {
    engine: BedrockEngine,
    /// Optional callback bumping the per-outcome
    /// `rhizome_idempotency_claims_total` metric. `None` = no
    /// telemetry (used by tests + the `clockwork-ferryman`-internal
    /// fixtures that don't link to `rhizome-node`).
    idempotency_observer: Option<IdempotencyObserver>,
}

impl BedrockStateMachine {
    #[must_use]
    pub fn new(engine: BedrockEngine) -> Self {
        Self {
            engine,
            idempotency_observer: None,
        }
    }

    /// Attach an observer for `claim_idempotency` outcomes. Used by
    /// `rhizome-node` to bridge SM apply into prometheus metrics
    /// without leaking telemetry deps into this crate.
    #[must_use]
    pub fn with_idempotency_observer(mut self, observer: IdempotencyObserver) -> Self {
        self.idempotency_observer = Some(observer);
        self
    }

    #[must_use]
    pub fn engine(&self) -> &BedrockEngine {
        &self.engine
    }
}

impl StateMachine for BedrockStateMachine {
    #[allow(
        clippy::too_many_lines,
        reason = "WriteCommand op dispatch is flat by design"
    )]
    fn apply(&mut self, entry: &[u8]) -> Result<Vec<u8>> {
        // An empty entry is a raft no-op (emitted on leader election).
        // Ignoring it keeps the state machine silent about raft-layer
        // bookkeeping the application never sees.
        if entry.is_empty() {
            return Ok(Vec::new());
        }

        let cmd = WriteCommand::decode(entry)?;

        // Idempotency dedupe. Non-empty key engages the dedupe
        // check; empty keys (default) keep the historical
        // unconditional-apply behaviour. The `now`/`expires_ms`
        // values were stamped by the proposer and are part of the
        // replicated entry, so every follower hits the same claim
        // outcome - required to keep apply deterministic.
        if !cmd.idempotency_key.is_empty() {
            let now = Hlc::new(cmd.idempotency_now_ms, 0);
            let expires_at = Hlc::new(cmd.idempotency_expires_ms, 0);
            let claim = self
                .engine
                .claim_idempotency(&cmd.idempotency_key, now, expires_at)?;
            if let Some(observer) = &self.idempotency_observer {
                observer(&claim);
            }
            match claim {
                ClaimResult::Claimed | ClaimResult::ExpiredReclaimed(_) => {
                    // Fresh (or expired-and-reclaimed) - fall through
                    // and apply the ops normally.
                }
                ClaimResult::AlreadyClaimed(_) => {
                    // Replay of a still-fresh claim. Skip ops; the
                    // original apply already mutated state. Returning
                    // an empty echo matches the success shape callers
                    // expect from `RaftNodeHandle::propose`.
                    return Ok(Vec::new());
                }
            }
        }

        // split each op into one of two execution paths and
        // apply them in two phases:
        //
        // 1. **Batch path** (`Put*`, `Delete*`, vector ops) goes
        //    through a single `engine.batch()` so RocksDB applies them
        //    atomically.
        // 2. **Standalone path** (`SoftDelete*`, `Restore*`) goes
        //    through engine-level helpers (multi-CF tombstones for
        //    soft-delete, read-then-write for restore) one at a time.
        //
        // Cross-phase atomicity is bounded: a crash between phases
        // leaves the batch durable while standalone ops haven't run.
        // SM apply is deterministic, so on raft replay both phases
        // re-execute idempotently (versioned writes overwrite at the
        // same HLC; soft-delete/restore engine helpers themselves
        // single-batch internally and are idempotent for the same
        // ts/ttl). The tx-level "all-or-nothing" guarantee held by
        // the caller is the SSI pivot check at `prepare_commit` -
        // we don't need RocksDB-level atomicity across phases.
        //
        // Order: the iteration order through `cmd.ops` determines
        // batch-path order; standalone ops are applied in the same
        // declared order they appeared in the WriteCommand. Mixed
        // workloads (e.g. `Put A; SoftDelete A; Restore A`) thus
        // see the documented sequence.

        // When the proposer stamped a `commit_at_ms`, mutating ops
        // go through `*_versioned` helpers so MVCC history accumulates
        // and `get_vertex_as_of(id, ts)` works. Zero = live-only path
        // (used by tests + the SM apply during recovery before MVCC
        // history is rebuilt; production proposers always stamp it).
        let commit_ts = if cmd.commit_at_ms == 0 {
            None
        } else {
            Some(Hlc::new(cmd.commit_at_ms, 0))
        };

        let mut batch = self.engine.batch();
        let mut standalone_ops: Vec<Kind> = Vec::new();

        for op in cmd.ops {
            let kind = op.kind.ok_or_else(|| {
                ClockworkError::InvalidState("WriteCommand op without kind".into())
            })?;
            match kind {
                Kind::PutVertex(v) => match commit_ts {
                    Some(ts) => {
                        batch.put_vertex_versioned(&v, ts)?;
                    }
                    None => {
                        batch.put_vertex(&v)?;
                    }
                },
                Kind::DeleteVertex(d) => match (commit_ts, d.cascade) {
                    (Some(ts), true) => {
                        batch.delete_vertex_versioned_cascade(d.id, ts)?;
                    }
                    (Some(ts), false) => {
                        batch.delete_vertex_versioned(d.id, ts)?;
                    }
                    (None, true) => {
                        batch.delete_vertex_cascade(d.id)?;
                    }
                    (None, false) => {
                        batch.delete_vertex(d.id)?;
                    }
                },
                Kind::PutEdge(e) => match commit_ts {
                    Some(ts) => {
                        batch.put_edge_versioned(&e, ts)?;
                    }
                    None => {
                        batch.put_edge(&e)?;
                    }
                },
                Kind::DeleteEdge(d) => match commit_ts {
                    Some(ts) => {
                        batch.delete_edge_versioned(d.from, &d.edge_type, d.to, ts)?;
                    }
                    None => {
                        batch.delete_edge(d.from, &d.edge_type, d.to)?;
                    }
                },
                Kind::PutVector(p) => {
                    let components = p.vector.map(|v| v.components).unwrap_or_default();
                    batch.put_vector(p.vertex_id, &components)?;
                }
                Kind::DeleteVector(id) => {
                    batch.delete_vector(id)?;
                }
                kind @ (Kind::SoftDeleteVertex(_)
                | Kind::SoftDeleteEdge(_)
                | Kind::RestoreVertex(_)
                | Kind::RestoreEdge(_)) => {
                    standalone_ops.push(kind);
                }
            }
        }

        // Phase 1: atomic batch.
        self.engine.apply(batch)?;

        // Phase 2: standalone ops in order. Echo only the LAST
        // standalone op's response - for tx-bound writes the
        // handler ignores echoes anyway (response is built from
        // the request payload), and autocommit RPCs only ever
        // propose one such op (Restore* is the single-op case).
        let mut last_echo: Vec<u8> = Vec::new();
        for kind in standalone_ops {
            last_echo = self.apply_standalone(kind)?;
        }
        Ok(last_echo)
    }

    fn snapshot(&self) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }

    fn restore(&mut self, _data: &[u8]) -> Result<()> {
        Ok(())
    }
}

impl BedrockStateMachine {
    /// Drive soft-delete / restore through the
    /// engine helpers. These ops can't share a `GraphBatch` with
    /// regular puts (they touch `CF_TOMBSTONE` plus do a read-then-
    /// write for restore), so they live on a separate apply branch.
    /// The return payload encodes the recovered entity for restore
    /// ops so the proposing handler can echo it back to the client.
    fn apply_standalone(&self, kind: Kind) -> Result<Vec<u8>> {
        match kind {
            Kind::SoftDeleteVertex(s) => {
                let ts = Hlc::new(s.deleted_at_ms, 0);
                let ttl = Duration::from_millis(s.expires_at_ms.saturating_sub(s.deleted_at_ms));
                if s.cascade {
                    // Soft-cascade: enumerate the incident edges
                    // first (using the live CFs - same source as the
                    // hard-cascade path), then soft-delete each one
                    // with the same ts/ttl, then the vertex itself.
                    //
                    // Intentional live
                    // read. SM apply runs sequentially under raft
                    // determinism: at this exact LSN the live mirror
                    // is byte-identical to `scan_out_edges_at(now)`
                    // because no other writer can interleave. Live
                    // is cheaper (one CF, no group-by). The list of
                    // edges produced here is what the SM commits as
                    // the cascade tombstone set; that list must be
                    // deterministic across replicas, and live-CF
                    // ordering at apply-time is the only source that
                    // is naturally identical on every replica.
                    let outs = self.engine.scan_out_edges(s.id)?;
                    let ins = self.engine.scan_in_edges(s.id)?;
                    for e in outs.iter().chain(ins.iter()) {
                        self.engine
                            .soft_delete_edge(e.from, &e.edge_type, e.to, ts, ttl)?;
                    }
                }
                self.engine.soft_delete_vertex(s.id, ts, ttl)?;
                Ok(Vec::new())
            }
            Kind::SoftDeleteEdge(s) => {
                let ts = Hlc::new(s.deleted_at_ms, 0);
                let ttl = Duration::from_millis(s.expires_at_ms.saturating_sub(s.deleted_at_ms));
                self.engine
                    .soft_delete_edge(s.from, &s.edge_type, s.to, ts, ttl)?;
                Ok(Vec::new())
            }
            Kind::RestoreVertex(r) => {
                let now = Hlc::new(r.expiry_check_ms, 0);
                let restore_at = Hlc::new(r.restore_at_ms, 0);
                let restored = self.engine.restore_vertex(r.id, now, restore_at)?;
                let resp = RestoreVertexResponse { vertex: restored };
                let mut buf = Vec::with_capacity(resp.encoded_len());
                resp.encode(&mut buf)?;
                Ok(buf)
            }
            Kind::RestoreEdge(r) => {
                let now = Hlc::new(r.expiry_check_ms, 0);
                let restore_at = Hlc::new(r.restore_at_ms, 0);
                let restored =
                    self.engine
                        .restore_edge(r.from, &r.edge_type, r.to, now, restore_at)?;
                let resp = RestoreEdgeResponse { edge: restored };
                let mut buf = Vec::with_capacity(resp.encoded_len());
                resp.encode(&mut buf)?;
                Ok(buf)
            }
            _ => Err(ClockworkError::InvalidState(
                "internal: non-standalone op routed to apply_standalone".into(),
            )),
        }
    }
}
