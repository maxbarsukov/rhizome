//! Top-level error type shared across crates.
//!
//! Each subsystem can extend this with its own variants via
//! `#[from]` conversions. Keeping one enum avoids boxing and makes
//! the error story uniform at the boundary (gRPC, REST).

use thiserror::Error;

pub type Result<T, E = RhizomeError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum RhizomeError {
    #[error("storage error: {0}")]
    Storage(String),

    #[error("consensus error: {0}")]
    Consensus(String),

    #[error("transaction aborted: {0}")]
    TxAborted(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("schema violation: {0}")]
    SchemaViolation(String),

    #[error("cancelled: {0}")]
    Cancelled(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

impl RhizomeError {
    #[must_use]
    pub fn not_found<S: Into<String>>(msg: S) -> Self {
        Self::NotFound(msg.into())
    }

    #[must_use]
    pub fn invalid<S: Into<String>>(msg: S) -> Self {
        Self::InvalidArgument(msg.into())
    }
}
