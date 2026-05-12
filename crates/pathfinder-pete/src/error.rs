//! Errors raised by the query layer.
//!
//! Wraps storage and transaction errors so callers see a single
//! surface. Storage/tx-originated variants fold into
//! `RhizomeError::Storage`; `InvalidQuery` folds into
//! `RhizomeError::InvalidArgument`.

use rhizome_common::RhizomeError;
use thiserror::Error;

pub type Result<T, E = PathError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum PathError {
    #[error("bedrock: {0}")]
    Bedrock(#[from] bedrock::BedrockError),

    #[error("tx: {0}")]
    Tx(#[from] transaxxxtion::TxError),

    #[error("invalid query: {0}")]
    InvalidQuery(String),

    #[error("cancelled: {0}")]
    Cancelled(String),
}

impl From<PathError> for RhizomeError {
    fn from(e: PathError) -> Self {
        match e {
            PathError::InvalidQuery(msg) => Self::InvalidArgument(msg),
            PathError::Cancelled(msg) => Self::Cancelled(msg),
            other => Self::Storage(other.to_string()),
        }
    }
}
