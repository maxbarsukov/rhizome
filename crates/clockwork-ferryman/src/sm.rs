//! State machine contract for raft-applied commands.
//!
//! Implementors receive committed entries in index order via [`apply`]
//! and return an opaque per-entry result that gets forwarded to the
//! originating proposal (if any). The bedrock-backed impl lands in
//! Commit 4; this trait is intentionally opaque over the payload so
//! testing doesn't require a full graph schema.
//!
//! [`apply`]: StateMachine::apply

use crate::Result;

pub trait StateMachine: Send + 'static {
    /// Apply one committed entry. Must be deterministic: replaying
    /// the same entries on a fresh machine must yield identical
    /// state. The returned bytes are handed back to the proposer.
    fn apply(&mut self, entry: &[u8]) -> Result<Vec<u8>>;

    /// Snapshot the machine's current state for log compaction. The
    /// returned blob must be self-contained - [`restore`] is expected
    /// to rebuild an equivalent machine from it alone.
    ///
    /// [`restore`]: StateMachine::restore
    fn snapshot(&self) -> Result<Vec<u8>>;

    /// Restore the machine from a prior snapshot. Called when the
    /// node receives an `InstallSnapshot` from a leader whose log
    /// has advanced past our applied index.
    fn restore(&mut self, data: &[u8]) -> Result<()>;
}
