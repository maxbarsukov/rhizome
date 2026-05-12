use thiserror::Error;

#[derive(Debug, Error)]
pub enum MetastoreError {
    #[error("raft error: {0}")]
    Raft(#[from] clockwork_ferryman::error::ClockworkError),
    #[error("bedrock error: {0}")]
    Bedrock(#[from] bedrock::BedrockError),
    #[error("serde_json: {0}")]
    SerdeJson(#[from] serde_json::Error),
    #[error("tonic status: {0}")]
    TonicStatus(#[from] tonic::Status),
    #[error("tonic transport: {0}")]
    TonicTransport(#[from] tonic::transport::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, MetastoreError>;
