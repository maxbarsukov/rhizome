//! Node-level errors.
//!
//! The binary is a thin composition layer - most failures originate
//! in one of the library crates and fold into `NodeError` so that
//! `main.rs` can surface a single, uniform error type. Config and CLI
//! validation errors live here too because they are the only failures
//! owned purely by this crate.

use std::path::PathBuf;

use rhizome_common::RhizomeError;
use thiserror::Error;

pub type Result<T, E = NodeError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum NodeError {
    #[error("config io at {path}: {source}")]
    ConfigIo {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("config parse at {path}: {source}")]
    ConfigParse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },

    #[error("invalid config: {0}")]
    InvalidConfig(String),

    #[error("bedrock: {0}")]
    Bedrock(#[from] bedrock::BedrockError),

    #[error("tx: {0}")]
    Tx(#[from] transaxxxtion::TxError),

    #[error("clockwork: {0}")]
    Clockwork(#[from] clockwork_ferryman::ClockworkError),

    #[error("registry: {0}")]
    Registry(String),

    #[error("runtime: {0}")]
    Runtime(String),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl From<NodeError> for RhizomeError {
    fn from(e: NodeError) -> Self {
        match e {
            NodeError::InvalidConfig(msg) => Self::InvalidArgument(msg),
            NodeError::ConfigIo { .. } | NodeError::ConfigParse { .. } => {
                Self::InvalidArgument(e.to_string())
            }
            NodeError::Bedrock(_)
            | NodeError::Tx(_)
            | NodeError::Clockwork(_)
            | NodeError::Registry(_)
            | NodeError::Runtime(_)
            | NodeError::Io(_) => Self::Storage(e.to_string()),
        }
    }
}
