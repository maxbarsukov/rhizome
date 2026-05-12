//! Re-export of the canonical TLS material loader. The implementation
//! lives in `clockwork-ferryman` so both `rhizome-node` and
//! `rhizome-metastore` can share a single `Arc<TlsContext>` definition.
//! This module exists for backward compatibility with existing
//! `use rhizome_node::transport::tls::{TlsContext, TlsMaterial};` callers.

pub use clockwork_ferryman::tls::{TlsContext, TlsError, TlsMaterial};
