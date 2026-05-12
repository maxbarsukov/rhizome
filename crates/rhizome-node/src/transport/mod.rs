//! - internal-cluster mTLS transport.
//!
//! Wraps `tonic`'s rustls-backed TLS for both server (`ShardService`,
//! `RaftTransport`, `Rhizome`, `Tx`, `Deadlock`) and client
//! (`RaftPeerPool`, `GrpcProbeDispatch`, `DeadlockReporter`,
//! `TxServiceClient`) sides. The full end-to-end behaviour:
//!
//! * Every node loads `(cert, key, ca)` triple from disk on boot.
//! * Server listeners accept only clients whose cert chain validates
//!   against `ca` and whose CN matches an entry in the per-peer
//!   `expected_cn` set (empty set => any CA-signed cert is accepted).
//! * Client `Endpoint`s are configured with the same `(cert, key, ca)`
//!   so peers see a verifiable client cert during handshake - that's
//!   the "mutual" in mTLS.
//! * `--insecure` (or `tls.mode = "disabled"` in TOML) disables both
//!   sides; intended for local CI / dev. Production deploys MUST run
//!   with mTLS.
//! * Rotation: SIGHUP on the node process triggers a fresh load of
//!   the (cert, key, ca) triple from disk. New listeners pick up the
//!   refreshed material; in-flight gRPC streams continue to use the
//!   old TLS context until they drain (rustls handles per-handshake
//!   negotiation, not per-stream re-negotiation).

pub mod tls;
