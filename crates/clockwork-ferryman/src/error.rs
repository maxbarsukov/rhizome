//! Errors raised by the consensus layer.

use rhizome_common::RhizomeError;
use thiserror::Error;

pub type Result<T, E = ClockworkError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum ClockworkError {
    #[error("storage: {0}")]
    Storage(#[from] bedrock::BedrockError),

    #[error("proto decode: {0}")]
    Decode(#[from] prost::DecodeError),

    #[error("proto encode: {0}")]
    Encode(#[from] prost::EncodeError),

    #[error("raft: {0}")]
    Raft(#[from] raft::Error),

    #[error("protobuf: {0}")]
    Protobuf(#[from] protobuf::ProtobufError),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid state: {0}")]
    InvalidState(String),
}

impl From<ClockworkError> for RhizomeError {
    fn from(e: ClockworkError) -> Self {
        Self::Consensus(e.to_string())
    }
}
