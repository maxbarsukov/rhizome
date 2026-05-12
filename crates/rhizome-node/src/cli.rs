//! Command-line argument parsing.
//!
//! CLI args are the top layer of the config precedence stack:
//!   defaults  <  TOML file  <  CLI args.
//!
//! The CLI layer is intentionally small. It's a thin dispatch so that
//! operators can script a node without writing a config file for
//! every one-off experiment; production deployments are expected to
//! pass `--config /etc/rhizome/node.toml`.

use std::path::PathBuf;

use clap::Parser;

/// `rhizome-node` command-line interface.
#[derive(Debug, Parser)]
#[command(version, about = "rhizome distributed graph node")]
pub struct Cli {
    /// Path to the TOML config file. Fields not set in the file fall
    /// back to defaults. CLI flags override both.
    #[arg(long, value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// Node id - unique within the cluster. Required if not in config.
    #[arg(long)]
    pub id: Option<u64>,

    /// On-disk data directory. Must exist and be writable.
    #[arg(long, value_name = "PATH")]
    pub data_dir: Option<PathBuf>,

    /// Address this node *listens* on for raft peer traffic
    /// (e.g. `0.0.0.0:7001`).
    #[arg(long)]
    pub peer_addr: Option<String>,

    /// Address for the public gRPC `ShardService` listener
    /// (e.g. `0.0.0.0:7000`).
    #[arg(long)]
    pub client_addr: Option<String>,

    /// Address this node publishes to etcd as its raft peer endpoint
    /// (e.g. `node1:7001` in Docker, or a routable host:port in a real
    /// deployment). Defaults to `peer_addr` when unset - fine for
    /// localhost dev, but a multi-container cluster must set it to a
    /// resolvable address since `0.0.0.0` isn't dialable cross-host.
    #[arg(long)]
    pub advertise_peer_addr: Option<String>,

    /// Address this node publishes to etcd for its client-side gRPC
    /// endpoint. Defaults to `client_addr` when unset.
    #[arg(long)]
    pub advertise_client_addr: Option<String>,

    /// Address for the HTTP health server (e.g. `0.0.0.0:7003`).
    #[arg(long)]
    pub health_addr: Option<String>,

    /// etcd endpoint list, comma-separated. Leave empty to run
    /// without a registry (useful for single-node dev).
    #[arg(long, value_delimiter = ',')]
    pub etcd: Vec<String>,

    /// gRPC endpoint of the control-plane orchestrator's
    /// `DeadlockService` (e.g. `http://orchestrator:7005`). When set,
    /// the node spawns a background reporter that pushes its local
    /// wait-for graph every tick for global cycle detection.
    /// When unset, the reporter stays off - local waits are still
    /// tracked, just not shared.
    #[arg(long, value_name = "URL")]
    pub deadlock_orchestrator: Option<String>,

    /// Isolation level chosen when a client opens an interactive
    /// transaction with `ISOLATION_LEVEL_UNSPECIFIED`. One of
    /// `read-committed`, `snapshot`, `serializable` (case-insensitive).
    /// Precedence: CLI flag > env `RHIZOME_DEFAULT_ISOLATION` > TOML
    /// `default_isolation` > built-in `snapshot`.
    #[arg(long, value_name = "LEVEL")]
    pub default_isolation: Option<String>,

    /// External-time oracle for commit-wait. One of `ntp`, `ptp`,
    /// `mock` (case-insensitive). `mock` is intended for tests only -
    /// using it in production silently disables external consistency.
    /// Precedence: CLI flag > env `RHIZOME_TRUETIME_SOURCE` > TOML
    /// `truetime_source` > built-in `ntp`.
    #[arg(long, value_name = "SOURCE")]
    pub truetime_source: Option<String>,

    /// Single-sided clock uncertainty epsilon in milliseconds. Drives the
    /// commit-wait window (`2epsilon` floor on write-tx latency). Default 7
    /// is calibrated for chrony-on-LAN; operators on noisier networks
    /// must measure their actual offset and override. Precedence:
    /// CLI flag > env `RHIZOME_TRUETIME_EPSILON_MS` > TOML
    /// `truetime_epsilon_ms` > built-in 7.
    #[arg(long, value_name = "MS")]
    pub truetime_epsilon_ms: Option<u64>,

    /// Path to the PTP hardware clock device (e.g. `/dev/ptp0`). Only
    /// consulted when `--truetime-source ptp`. Defaults to `/dev/ptp0`
    /// at validation if unset.
    #[arg(long, value_name = "PATH")]
    pub truetime_ptp_device: Option<PathBuf>,

    /// Cadence in seconds for the background raft-log compaction loop
    ///. `0` disables the loop. Default 60 s.
    #[arg(long, value_name = "SECS")]
    pub raft_compaction_interval_secs: Option<u64>,

    /// How many most-recent applied entries to keep in the raft log.
    /// Default 1024. Drives the compaction window:
    /// `compact_to = applied_index - retain`.
    #[arg(long, value_name = "ENTRIES")]
    pub raft_retain_log_entries: Option<u64>,

    /// Cadence in seconds for the MVCC prune loop.
    /// `0` disables pruning. Default 600 s.
    #[arg(long, value_name = "SECS")]
    pub mvcc_prune_interval_secs: Option<u64>,

    /// Time-travel window in milliseconds. Versions older than this
    /// are eligible for pruning. Default 7 days.
    #[arg(long, value_name = "MS")]
    pub mvcc_max_age_ms: Option<u64>,

    /// Per-entity floor: never prune below this many most-recent
    /// versions. Default 2.
    #[arg(long, value_name = "N")]
    pub mvcc_min_versions_to_keep: Option<u32>,

    /// Cadence in seconds for the idempotency CF GC loop. `0`
    /// disables. Default 3600 s.
    #[arg(long, value_name = "SECS")]
    pub idempotency_gc_interval_secs: Option<u64>,

    /// Per-claim idempotency lifetime in milliseconds. Default 24 h.
    /// A retry of the same key within this window is deduped.
    #[arg(long, value_name = "MS")]
    pub idempotency_ttl_ms: Option<u64>,

    /// Cadence in seconds for the soft-delete tombstone GC loop
    ///. `0` disables. Default 3600 s.
    #[arg(long, value_name = "SECS")]
    pub tombstone_gc_interval_secs: Option<u64>,

    /// Soft-delete recovery window in milliseconds. Every default
    /// `DeleteVertex` / `DeleteEdge` (no `purge`) writes a tombstone
    /// that lives this long before becoming purgeable. Default 30 d.
    #[arg(long, value_name = "MS")]
    pub soft_delete_ttl_ms: Option<u64>,

    /// Cadence in seconds for the orphan-lock cleanup loop
    ///. `0` disables. Default 30 s - orphans block
    /// readers, so the loop runs faster than the GC loops above.
    #[arg(long, value_name = "SECS")]
    pub lock_cleanup_interval_secs: Option<u64>,

    /// Run an ignore-TTL `reconcile_all` lock pass at boot
    ///. Default `true` - clears straggler locks left
    /// behind by a crashed previous run even when they're inside
    /// their nominal TTL.
    #[arg(long, value_name = "BOOL")]
    pub lock_cleanup_reconcile_on_boot: Option<bool>,

    /// mTLS - path to this node's leaf certificate (PEM).
    #[arg(long, value_name = "PATH")]
    pub tls_cert_path: Option<PathBuf>,

    /// mTLS - path to this node's private key (PEM, PKCS#8 or RSA).
    #[arg(long, value_name = "PATH")]
    pub tls_key_path: Option<PathBuf>,

    /// mTLS - path to the CA bundle (PEM) trusted for peer
    /// cert validation.
    #[arg(long, value_name = "PATH")]
    pub tls_ca_path: Option<PathBuf>,

    /// mTLS - optional CN allow-list. Comma-separated. Empty
    /// (default) accepts any cert validated by the CA bundle.
    #[arg(long, value_delimiter = ',')]
    pub tls_expected_cns: Vec<String>,

    /// mTLS - opt out of TLS for local CI / dev. When set
    /// AND `--tls-cert/--tls-key/--tls-ca` are all unset, transport
    /// runs without encryption. Production deploys MUST NOT use
    /// this flag.
    #[arg(long)]
    pub insecure: Option<bool>,
}
