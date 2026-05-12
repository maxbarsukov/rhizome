//! Shared primitives used across all rhizome crates.
//!
//! Kept deliberately small: newtype IDs, a single error enum, and a
//! Hybrid Logical Clock. Anything crate-specific stays in its own crate.

pub mod error;
pub mod hlc;
pub mod id;
pub mod time;

pub use error::{Result, RhizomeError};
pub use hlc::{Hlc, HlcClock};
pub use id::{EdgeId, ShardId, VertexId};
pub use time::{MockTrueTime, NtpTrueTime, TimeInterval, TrueTime};

#[cfg(target_os = "linux")]
pub use time::PtpTrueTime;
