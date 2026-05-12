//! Network-aware [`PrimaryProbe`] for cross-shard orphan resolution.
//!
//! The local probe in `bedrock::resolver` can only see state on the
//! node it's bound to. When the primary of an orphan lock lives on a
//! different shard - the common case in a real multi-node cluster -
//! resolving the lock requires calling the remote shard and asking
//! "what happened to tx X?" This module implements that dispatch.
//!
//! # Why a trait, not a concrete gRPC client
//!
//! Transaction-layer code (readers, cleanup worker) must work the
//! same in tests (no runtime, no network), in single-process setups
//! (in-memory dispatch), and in real deployments (tonic over TCP).
//! [`ClassifyChannel`] is the abstraction that lets all three plug
//! in without the resolver knowing anything about tokio or tonic.
//! The node crate ships a [`ClassifyChannel`] impl backed by the
//! `rhizome.v1.TxService` gRPC client; the test here exercises the
//! routing with a hand-rolled in-memory channel.
//!
//! # Thread model
//!
//! [`PrimaryProbe::classify`] is a synchronous call (it runs inside
//! the equally synchronous [`bedrock::resolver::LockResolver`]). A
//! gRPC-backed channel implementation bridges to async by blocking
//! on a runtime handle. That is acceptable here because resolve is
//! rare (only fires on lock discovery) and typically off the hot
//! read path - orphan locks are pathological. The trait stays sync
//! so callers don't have to leak tokio into resolver internals.

use bedrock::resolver::{LocalPrimaryProbe, PrimaryProbe, TxStatus};
use bedrock::BedrockError;
use rhizome_common::hlc::Hlc;

/// Error alias exposed to [`ClassifyChannel`] implementations. Boxed
/// so tonic `Status`, io errors, and channel-specific types can all
/// share one signature without forcing callers to depend on bedrock's
/// error taxonomy.
pub type ChannelError = Box<dyn std::error::Error + Send + Sync>;

/// Result alias for [`ClassifyChannel`].
pub type ChannelResult<T> = std::result::Result<T, ChannelError>;

/// Abstracted RPC channel for [`NetworkPrimaryProbe`]. Implementations
/// resolve a primary that lives on `primary_shard` - typically by
/// issuing a `TxService.Classify` call - and return its
/// [`TxStatus`].
///
/// Implementations MUST be side-effect-free with respect to the
/// primary's storage state: they answer questions, they don't mutate.
/// A channel that sees a transient network failure should surface it
/// as an error (so the resolver keeps the lock in `Pending`) rather
/// than fabricating an `Aborted` classification - the whole point of
/// Percolator's resolver is that misclassifying an in-flight tx as
/// aborted loses committed writes.
pub trait ClassifyChannel: Send + Sync {
    /// Classify the tx owning `primary_key` on the remote shard.
    fn classify(
        &self,
        primary_shard: u32,
        primary_key: &[u8],
        start_ts: Hlc,
        now_ms: u64,
    ) -> ChannelResult<TxStatus>;
}

/// Probe that routes classification requests locally or across the
/// network based on the primary's shard id.
///
/// * If `primary_shard == local_shard`, the query is answered from the
///   engine the probe was built with (no RPC).
/// * Otherwise, the query is dispatched through the [`ClassifyChannel`]
///   - the node impl typically forwards to the owning peer's
///   `TxService.Classify` RPC.
///
/// Holding both endpoints in the same struct means the resolver only
/// knows about one [`PrimaryProbe`]; it doesn't need to inspect the
/// lock to decide between "ask locally" and "ask remotely".
pub struct NetworkPrimaryProbe<'a, C: ClassifyChannel> {
    local: LocalPrimaryProbe<'a>,
    channel: C,
    local_shard: u32,
}

impl<'a, C: ClassifyChannel> NetworkPrimaryProbe<'a, C> {
    /// Build a probe bound to `local_shard`. `local` MUST be configured
    /// for the same shard id - the local/remote routing decision below
    /// assumes that invariant.
    #[must_use]
    pub const fn new(local: LocalPrimaryProbe<'a>, channel: C, local_shard: u32) -> Self {
        Self {
            local,
            channel,
            local_shard,
        }
    }
}

impl<C: ClassifyChannel> PrimaryProbe for NetworkPrimaryProbe<'_, C> {
    fn classify(
        &self,
        primary_shard: u32,
        primary_key: &[u8],
        start_ts: Hlc,
        now_ms: u64,
    ) -> std::result::Result<TxStatus, BedrockError> {
        if primary_shard == self.local_shard {
            return self
                .local
                .classify(primary_shard, primary_key, start_ts, now_ms);
        }
        self.channel
            .classify(primary_shard, primary_key, start_ts, now_ms)
            .map_err(|e| BedrockError::Remote(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bedrock::resolver::LocalPrimaryProbe;
    use bedrock::BedrockEngine;
    use std::sync::atomic::{AtomicU32, Ordering};

    // In-memory channel that records what it was asked and returns a
    // caller-configured answer. Exists only for tests - the real node
    // implementation lives in rhizome-node/src/services/tx.rs.
    struct FakeChannel {
        reply: TxStatus,
        calls: AtomicU32,
        last_shard: AtomicU32,
    }

    impl FakeChannel {
        fn new(reply: TxStatus) -> Self {
            Self {
                reply,
                calls: AtomicU32::new(0),
                last_shard: AtomicU32::new(0),
            }
        }
    }

    impl ClassifyChannel for FakeChannel {
        fn classify(
            &self,
            primary_shard: u32,
            _primary_key: &[u8],
            _start_ts: Hlc,
            _now_ms: u64,
        ) -> ChannelResult<TxStatus> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.last_shard.store(primary_shard, Ordering::Relaxed);
            Ok(self.reply)
        }
    }

    #[test]
    fn local_shard_queries_go_through_local_probe() {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let channel = FakeChannel::new(TxStatus::Pending);

        let probe = NetworkPrimaryProbe::new(LocalPrimaryProbe::new(&engine, 0), channel, 0);
        let primary_key = bedrock::lock::vertex_lock_key(1).to_vec();

        // No write, no lock -> local probe returns Aborted. Channel is
        // not touched.
        let out = probe.classify(0, &primary_key, Hlc::new(1, 0), 0).unwrap();
        assert_eq!(out, TxStatus::Aborted);
        assert_eq!(probe.channel.calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn remote_shard_queries_go_through_channel() {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let channel = FakeChannel::new(TxStatus::Pending);

        let probe = NetworkPrimaryProbe::new(LocalPrimaryProbe::new(&engine, 0), channel, 0);
        let out = probe
            .classify(7, b"remote-key", Hlc::new(42, 0), 0)
            .unwrap();

        assert_eq!(out, TxStatus::Pending);
        assert_eq!(probe.channel.calls.load(Ordering::Relaxed), 1);
        assert_eq!(probe.channel.last_shard.load(Ordering::Relaxed), 7);
    }

    #[test]
    fn remote_committed_reply_is_forwarded() {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        let commit_ts = Hlc::new(99, 1);
        let channel = FakeChannel::new(TxStatus::Committed {
            commit_ts,
            op: bedrock::write_col::WriteOp::Put,
        });

        let probe = NetworkPrimaryProbe::new(LocalPrimaryProbe::new(&engine, 0), channel, 0);
        let out = probe.classify(3, b"somewhere", Hlc::new(10, 0), 0).unwrap();
        match out {
            TxStatus::Committed { commit_ts: ts, op } => {
                assert_eq!(ts, commit_ts);
                assert_eq!(op, bedrock::write_col::WriteOp::Put);
            }
            _ => panic!("expected Committed, got {out:?}"),
        }
    }
}
