//! Errors raised by the storage engine.
//!
//! Converted into `RhizomeError::Storage` at the crate boundary so
//! higher layers see a uniform error surface.

use rhizome_common::RhizomeError;
use thiserror::Error;

pub type Result<T, E = BedrockError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum BedrockError {
    #[error("rocksdb: {0}")]
    Rocks(#[from] rocksdb::Error),

    #[error("proto decode: {0}")]
    Decode(#[from] prost::DecodeError),

    #[error("proto encode: {0}")]
    Encode(#[from] prost::EncodeError),

    #[error("missing column family: {0}")]
    MissingCf(&'static str),

    #[error("invalid key: {0}")]
    InvalidKey(String),

    #[error("invalid value: {0}")]
    InvalidValue(String),

    #[error("dimension mismatch: stored {stored}, query {query}")]
    DimensionMismatch { stored: usize, query: usize },

    /// A dependency outside the engine (e.g. a cross-shard RPC backing a
    /// [`crate::resolver::PrimaryProbe`]) failed. Surfaced here because
    /// the resolver API is sync and error-typed against `BedrockError`;
    /// the variant is free-form so network/IO/auth causes share one
    /// pathway without each layer owning its own error translation.
    #[error("remote probe: {0}")]
    Remote(String),
}

impl From<BedrockError> for RhizomeError {
    fn from(e: BedrockError) -> Self {
        Self::Storage(e.to_string())
    }
}
