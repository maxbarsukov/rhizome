//! Errors raised by the transaction manager.
//!
//! `TxError` wraps storage-layer errors and adds transaction-specific
//! variants (aborts, conflicts, decode failures on versioned values).
//! Converts into `RhizomeError::Storage` at the crate boundary so
//! higher layers see a uniform surface.

use rhizome_common::RhizomeError;
use thiserror::Error;

pub type Result<T, E = TxError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum TxError {
    #[error("bedrock: {0}")]
    Bedrock(#[from] bedrock::BedrockError),

    #[error("rocksdb: {0}")]
    Rocks(#[from] rocksdb::Error),

    #[error("proto decode: {0}")]
    Decode(#[from] prost::DecodeError),

    #[error("invalid mvcc key: {0}")]
    InvalidKey(String),

    #[error("invalid mvcc value: {0}")]
    InvalidValue(String),

    #[error("invalid tx state: {0}")]
    InvalidState(String),

    /// The read or prewrite could not proceed because another tx
    /// holds a conflicting lock that the resolver classified as
    /// [`Pending`](bedrock::resolver::ResolveReport::Pending). Safe
    /// retry policy: back off, refresh `now_ms`, retry. Surfaces
    /// from [`Transaction::get_vertex`] / [`Transaction::get_edge`]
    /// when the buffered op encounters a live primary lock.
    ///
    /// [`Transaction::get_vertex`]: crate::tx::Transaction::get_vertex
    /// [`Transaction::get_edge`]: crate::tx::Transaction::get_edge
    #[error("write conflict: {0}")]
    WriteConflict(String),

    /// The SSI conflict graph detected a dangerous structure involving
    /// this transaction: it has both an incoming and an outgoing
    /// rw-dependency with concurrent transactions (Cahill-Fekete-Rohm
    /// pivot rule). The only safe resolution is to abort one of the
    /// three; our policy aborts the committing tx. Retry is safe once
    /// the concurrent conflicting txs have settled.
    #[error("serialization failure: {0}")]
    SerializationFailure(String),

    /// The global deadlock detector picked this transaction as the
    /// cycle-breaking victim (minimum-work heuristic). The caller
    /// should treat this as a fail-fast abort: do not retry in place,
    /// back off and let the original caller rebuild its request on
    /// fresh state.
    #[error("victim of deadlock: tx {0}")]
    VictimOfDeadlock(u64),

    /// A semantic invariant of the graph schema was violated by the
    /// caller's request. Examples:
    ///
    ///   * `DeleteVertex(id, mode = Restrict)` against a vertex that
    ///     still has incident edges at `tx.start_ts`.
    ///   * Buffered `Put -> Restore` or `Restore -> Put` for the same
    ///     entity in the same transaction.
    ///
    /// Distinct from [`InvalidState`](Self::InvalidState) (which
    /// covers transaction-machinery errors like double-commit) and
    /// from [`WriteConflict`](Self::WriteConflict) /
    /// [`SerializationFailure`](Self::SerializationFailure) (which
    /// describe concurrency-control aborts the caller can retry).
    /// Maps to gRPC `Code::FailedPrecondition` at the boundary -
    /// the caller has to fix their request before retry, no amount
    /// of backoff helps.
    #[error("constraint violation: {0}")]
    ConstraintViolation(String),
}

impl From<TxError> for RhizomeError {
    fn from(e: TxError) -> Self {
        Self::Storage(e.to_string())
    }
}
