//! Node configuration.
//!
//! Precedence (lowest to highest):
//!   1. Built-in defaults (see `NodeConfig::default`);
//!   2. TOML config file, when `--config` is supplied;
//!   3. CLI flags from [`crate::cli::Cli`].
//!
//! The final config is validated once in [`NodeConfig::validate`] so
//! the rest of the binary can assume every field is well-formed.
//!
//! Precedence is **defaults < TOML file < env vars < CLI flags**.
//! Each tunable that admits an env override has a `RHIZOME_*` const
//! defined below (e.g. [`ENV_DEFAULT_ISOLATION`],
//! [`ENV_TRUETIME_SOURCE`]) - process managers (systemd, Kubernetes)
//! can wire env vars without going through CLI.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use transaxxxtion::IsolationLevel;

use crate::cli::Cli;
use crate::error::{NodeError, Result};

/// Env-var override for [`NodeConfig::default_isolation`]. Applied in
/// [`NodeConfig::resolve`] between the file layer and the CLI overlay:
/// file < env < CLI. Scoping the env lookup to a single field keeps
/// the configuration story simple - everything else still comes from
/// the TOML file or CLI flags.
pub const ENV_DEFAULT_ISOLATION: &str = "RHIZOME_DEFAULT_ISOLATION";

/// Env-var override for [`TrueTimeConfig::source`]. Same precedence as
/// [`ENV_DEFAULT_ISOLATION`]: file < env < CLI. Accepts the same names
/// as the CLI flag (`ntp` | `ptp` | `mock`, case-insensitive).
pub const ENV_TRUETIME_SOURCE: &str = "RHIZOME_TRUETIME_SOURCE";

/// Env-var override for [`TrueTimeConfig::epsilon_ms`].
pub const ENV_TRUETIME_EPSILON_MS: &str = "RHIZOME_TRUETIME_EPSILON_MS";

/// Default uncertainty when no operator value is supplied. Matches
/// [`rhizome_common::time::NtpTrueTime::DEFAULT`] (chrony-on-LAN
/// calibration). Operators on noisier networks (public NTP pool,
/// cross-region) **must** override this - see ADR-002 Update.
pub const DEFAULT_TRUETIME_EPSILON_MS: u64 = 7;

/// Port defaults. Operators rarely need to override these but we keep
/// them as constants so dev scripts have a single source of truth.
const DEFAULT_CLIENT_PORT: u16 = 7000;
const DEFAULT_PEER_PORT: u16 = 7001;
const DEFAULT_HEALTH_PORT: u16 = 7003;

/// External-time oracle selection (see ADR-002). Drives which
/// [`rhizome_common::time::TrueTime`] implementation `main.rs`
/// instantiates. The oracle is **mandatory** for external consistency
/// guarantees - the only reason `Mock` exists in the production
/// config surface is because
/// the `rhizome-node` integration tests need a deterministic epsilon without
/// a real wall clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrueTimeSource {
    /// `NtpTrueTime` over `SystemTime::now`. The default.
    Ntp,
    /// `PtpTrueTime` over `/dev/ptpN` (Linux only). Sub-microsecond epsilon
    /// when the PTP servo is locked. The device path is carried in
    /// [`TrueTimeConfig::ptp_device`].
    Ptp,
    /// `MockTrueTime`. **Tests only.** Reaching for it in production
    /// silently disables external-consistency guarantees, so the validator
    /// keeps it usable but operators are expected to leave it alone.
    Mock,
}

/// Resolved oracle configuration. Built once in
/// [`NodeConfig::validate`]; `main.rs` consumes it to construct
/// `Arc<dyn TrueTime>` before wiring the `TxManager`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrueTimeConfig {
    pub source: TrueTimeSource,
    /// Single-sided uncertainty epsilon in milliseconds. Commit-wait blocks
    /// for `2epsilon` before ACK, so this directly bounds write-tx latency.
    pub epsilon_ms: u64,
    /// `/dev/ptpN` path when `source == Ptp`. Defaults to `/dev/ptp0`.
    /// Ignored for other sources but preserved across overlays so a
    /// TOML-level value survives an env-only switch to `ntp`.
    pub ptp_device: PathBuf,
}

impl Default for TrueTimeConfig {
    fn default() -> Self {
        Self {
            source: TrueTimeSource::Ntp,
            epsilon_ms: DEFAULT_TRUETIME_EPSILON_MS,
            ptp_device: PathBuf::from("/dev/ptp0"),
        }
    }
}

/// Default cadence for the soft-delete tombstone GC loop. Tombstones
/// can persist for the full TTL window before becoming eligible -
/// running the sweep hourly is plenty for any realistic TTL >= 1h.
pub const DEFAULT_TOMBSTONE_GC_INTERVAL_SECS: u64 = 3600;
/// Default soft-delete TTL window. 30 days is long enough for
/// realistic recovery use cases (accidental deletes, manual review)
/// without holding tombstones indefinitely.
pub const DEFAULT_SOFT_DELETE_TTL_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Default cadence for the idempotency CF GC loop. Idempotency
/// claims occupy `[24:claim_record]` per key - pruning hourly is
/// plenty even on a heavily-retried client.
pub const DEFAULT_IDEMPOTENCY_GC_INTERVAL_SECS: u64 = 3600;
/// Default lifetime of an idempotency claim. After this window a
/// retry of the same key is treated as a fresh request - fits the
/// "client retry" use-case (seconds-minutes) with comfortable
/// headroom for sluggish networks.
pub const DEFAULT_IDEMPOTENCY_TTL_MS: u64 = 24 * 60 * 60 * 1000;

/// Default cadence for the MVCC retention loop. Pruning is a full
/// CF scan, so 10 minutes is a sensible balance between disk
/// pressure under sustained writes and scan-cost on quiet nodes.
pub const DEFAULT_MVCC_PRUNE_INTERVAL_SECS: u64 = 600;
/// Default MVCC time-travel window. Versions older than `now -
/// max_age_ms` are candidates for pruning; one week covers any
/// realistic time-travel use case while keeping disk usage bounded.
pub const DEFAULT_MVCC_MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// Default floor for per-entity version retention. Never prune below
/// 2 most-recent versions so a snapshot read at any HLC strictly
/// earlier than the live row still hits a valid prior version.
pub const DEFAULT_MVCC_MIN_VERSIONS_TO_KEEP: u32 = 2;

/// Default cadence for the lock-cleanup loop. Locks past
/// their per-row TTL are orphans that block readers; sweeping every
/// 30 s catches them well before any caller hits a sustained
/// `WriteConflict` retry storm. Faster than the idempotency / MVCC
/// loops because the impact of an unreaped orphan is direct
/// reader-blocking, not background storage growth.
pub const DEFAULT_LOCK_CLEANUP_INTERVAL_SECS: u64 = 30;

/// Default cadence for the raft-log compaction loop (`main.rs`).
/// Long enough that the loop never dominates a quiet node, short
/// enough that a busy single-node binary doesn't grow the log past
/// hundreds of MB before the next pass.
pub const DEFAULT_RAFT_COMPACTION_INTERVAL_SECS: u64 = 60;
/// Default retention window for raft-log compaction. Keeps the latest
/// 1024 applied entries available without snapshot install - enough
/// headroom for in-flight conf changes and any follower briefly
/// behind the leader without forcing a full SM snapshot. Single-node
/// deployments can pick anything >= 1; multi-voter clusters should
/// not lower this below the typical replication lag in entries.
pub const DEFAULT_RAFT_RETAIN_LOG_ENTRIES: u64 = 1024;

/// Soft-delete policy. `ttl_ms` is the
/// recovery window every `Rhizome.DeleteVertex`/`DeleteEdge` (with
/// `purge = false`, the default) writes onto its tombstone;
/// `gc_interval_secs` drives the background loop that calls
/// `engine.purge_expired_tombstones`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SoftDeleteConfig {
    /// GC loop cadence in seconds. `0` disables the loop -
    /// tombstones live forever until a manual purge.
    pub gc_interval_secs: u64,
    /// Per-tombstone lifetime in milliseconds.
    pub ttl_ms: u64,
}

impl Default for SoftDeleteConfig {
    fn default() -> Self {
        Self {
            gc_interval_secs: DEFAULT_TOMBSTONE_GC_INTERVAL_SECS,
            ttl_ms: DEFAULT_SOFT_DELETE_TTL_MS,
        }
    }
}

/// Idempotency dedupe policy.
///
/// `ttl_ms` controls how long a `claim_idempotency` record stays
/// fresh - every non-empty `idempotency_key` in
/// `CreateVertex` / `CreateEdge` is stamped with
/// `expires_ms = now + ttl_ms` at propose time. The same `ttl_ms`
/// is the floor of the GC window: the background loop sweeps
/// `purge_expired_idempotency(now)` so old records don't accumulate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdempotencyConfig {
    /// GC loop cadence in seconds. `0` disables the loop - claims
    /// stay until manually purged; the dedupe check on apply still
    /// works.
    pub gc_interval_secs: u64,
    /// Per-claim lifetime in milliseconds.
    pub ttl_ms: u64,
}

impl Default for IdempotencyConfig {
    fn default() -> Self {
        Self {
            gc_interval_secs: DEFAULT_IDEMPOTENCY_GC_INTERVAL_SECS,
            ttl_ms: DEFAULT_IDEMPOTENCY_TTL_MS,
        }
    }
}

/// Lock-cleanup policy. Drives the background
/// loop that calls `LockCleanupWorker::run_once` so orphan
/// Percolator locks (writers crashed past their per-row TTL) get
/// resolved promptly instead of blocking concurrent readers.
///
/// Per-lock TTL is stamped at prewrite time by the coordinator and
/// lives in `LockMeta.expires_ms` - this struct does **not** carry a
/// TTL because the cleanup pass is purely reactive (TTL-already-past).
/// `reconcile_on_boot` runs `LockCleanupWorker::reconcile_all` once
/// at node start regardless of TTL: locks left behind by a previous
/// crashed run may still be inside their nominal TTL window but
/// their coordinator is gone, so letting them sit blocks readers
/// for no reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockCleanupConfig {
    /// Cleanup loop cadence in seconds. `0` disables the loop -
    /// orphan locks linger until the next process restart with
    /// `reconcile_on_boot = true` or a manual sweep.
    pub interval_secs: u64,
    /// Whether to run an ignore-TTL reconcile at boot. Recommended
    /// `true` for production - rolls forward / rolls back any
    /// straggler locks from the previous incarnation in one pass.
    pub reconcile_on_boot: bool,
}

impl Default for LockCleanupConfig {
    fn default() -> Self {
        Self {
            interval_secs: DEFAULT_LOCK_CLEANUP_INTERVAL_SECS,
            reconcile_on_boot: true,
        }
    }
}

/// MVCC retention policy. Drives the background loop
/// that calls `BedrockEngine::prune_mvcc_before` so vertex/edge
/// version history stays bounded under sustained writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MvccRetentionConfig {
    /// Loop cadence. `0` disables pruning entirely (operators with an
    /// external retention story may want this; the default always
    /// runs).
    pub interval_secs: u64,
    /// Time-travel window in milliseconds - versions strictly older
    /// than `now() - max_age_ms` become eligible for pruning. Reads
    /// at HLCs further in the past than this window may legitimately
    /// see `OutOfRange` once that read path is wired.
    pub max_age_ms: u64,
    /// Per-entity floor: never drop below this many most-recent
    /// versions, regardless of `max_age_ms`. Guards low-churn
    /// entities (one write years ago) from losing their only row.
    pub min_versions_to_keep: u32,
}

impl Default for MvccRetentionConfig {
    fn default() -> Self {
        Self {
            interval_secs: DEFAULT_MVCC_PRUNE_INTERVAL_SECS,
            max_age_ms: DEFAULT_MVCC_MAX_AGE_MS,
            min_versions_to_keep: DEFAULT_MVCC_MIN_VERSIONS_TO_KEEP,
        }
    }
}

/// Raft log compaction policy. Drives the background loop in
/// `main.rs` that periodically asks the raft node to drop log
/// entries below `applied_index - retain_log_entries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftCompactionConfig {
    /// Loop cadence. `0` disables the loop entirely (operators may
    /// want this on extremely write-bound nodes where compaction
    /// pressure shifts to a different schedule, but the default is
    /// always to run).
    pub interval_secs: u64,
    /// Number of most-recent applied entries to keep in the log.
    /// Smaller = tighter disk usage, but a follower that briefly
    /// falls more than this many entries behind needs a full
    /// snapshot install (which is currently a stub - see ADR-005).
    pub retain_log_entries: u64,
}

impl Default for RaftCompactionConfig {
    fn default() -> Self {
        Self {
            interval_secs: DEFAULT_RAFT_COMPACTION_INTERVAL_SECS,
            retain_log_entries: DEFAULT_RAFT_RETAIN_LOG_ENTRIES,
        }
    }
}

/// Resolved configuration for a running node. Every field is
/// non-optional after [`NodeConfig::validate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeConfig {
    pub id: u64,
    pub data_dir: PathBuf,
    pub client_addr: SocketAddr,
    pub peer_addr: SocketAddr,
    pub health_addr: SocketAddr,
    /// Opaque `host:port` string this node publishes to etcd as its
    /// client-side gRPC endpoint. Defaults to `client_addr` when the
    /// CLI / file layer does not override it.
    pub advertise_client_addr: String,
    /// Opaque `host:port` string this node publishes to etcd as its
    /// raft peer endpoint. Defaults to `peer_addr` when unset.
    pub advertise_peer_addr: String,
    pub etcd: Vec<String>,
    /// Optional gRPC endpoint of the orchestrator's deadlock service.
    /// `None` disables the reporter (local wait-graph still tracks,
    /// but nothing is pushed). See.
    pub deadlock_orchestrator: Option<String>,
    /// Isolation level chosen when a client opens an interactive
    /// transaction with `ISOLATION_LEVEL_UNSPECIFIED`. Defaults to
    /// [`IsolationLevel::Snapshot`] - matches the historical baseline;
    /// operators can tighten to Serializable or relax to `ReadCommitted`
    /// per deployment via `--default-isolation` or `RHIZOME_DEFAULT_ISOLATION`.
    pub default_isolation: IsolationLevel,
    /// external-time oracle. The node always builds a
    /// `Arc<dyn TrueTime>` from this - there is no "no oracle" path in
    /// the production binary, since external consistency requires commit-wait.
    pub truetime: TrueTimeConfig,
    /// Raft log compaction policy. The background loop in
    /// `main.rs` calls `RaftNodeHandle::compact_log` on this cadence;
    /// the node truncates entries whose index falls below
    /// `applied_index - retain_log_entries`.
    pub raft_compaction: RaftCompactionConfig,
    /// MVCC retention policy. Drives the background loop
    /// that calls `BedrockEngine::prune_mvcc_before`.
    pub mvcc_retention: MvccRetentionConfig,
    /// Idempotency dedupe policy. Drives both the
    /// proposer-side stamping (`ttl_ms`) and the background GC
    /// loop (`gc_interval_secs`).
    pub idempotency: IdempotencyConfig,
    /// Soft-delete policy. Drives the recovery
    /// window stamped on every default `DeleteVertex`/`DeleteEdge`
    /// (no `purge`) and the tombstone-CF GC loop.
    pub soft_delete: SoftDeleteConfig,
    /// Percolator lock-cleanup policy. Drives the
    /// background loop that resolves orphan locks past their per-row
    /// TTL plus an optional boot-time reconcile pass.
    pub lock_cleanup: LockCleanupConfig,
    /// mTLS configuration. `None` => insecure transport (dev /
    /// CI only). `Some(_)` requires three PEM files on disk and the
    /// resulting `ServerTlsConfig` / `ClientTlsConfig` is enforced
    /// for both peer raft transport and node-side gRPC service
    /// listeners.
    pub tls: Option<TlsConfig>,
}

/// - mTLS material paths + per-peer cert allow-list.
/// `expected_cns` is enforced at the application layer (gateway-side
/// pin checks happen on dial); the kernel TLS handshake itself
/// trusts any CA-signed leaf, so the CN allow-list is the only
/// defence against a leaked CA-signed cert from outside the cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub ca_path: PathBuf,
    /// Optional CN allow-list. Empty means "accept any cert validated
    /// by the CA bundle". Non-empty means the peer's leaf cert CN
    /// must be a member.
    pub expected_cns: std::collections::BTreeSet<String>,
}

/// Raw on-disk / CLI-input form. All fields optional so the three
/// layers (defaults / file / CLI) can each supply a subset.
#[derive(Debug, Default, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct RawConfig {
    pub id: Option<u64>,
    pub data_dir: Option<PathBuf>,
    pub client_addr: Option<String>,
    pub peer_addr: Option<String>,
    pub advertise_client_addr: Option<String>,
    pub advertise_peer_addr: Option<String>,
    pub health_addr: Option<String>,
    #[serde(default)]
    pub etcd: Vec<String>,
    pub deadlock_orchestrator: Option<String>,
    /// Raw name of the default isolation level. Parsed via
    /// [`parse_isolation`] on validation. Case-insensitive; accepted
    /// values are `read-committed`, `snapshot`, `serializable`.
    pub default_isolation: Option<String>,
    /// Raw name of the `TrueTime` source. Case-insensitive; accepted
    /// values are `ntp`, `ptp`, `mock`. Parsed via
    /// [`parse_truetime_source`] on validation.
    pub truetime_source: Option<String>,
    /// Raw uncertainty epsilon in milliseconds. Reused as-is for `Ntp` /
    /// `Mock` and as the fallback epsilon for `Ptp` when the servo is
    /// unlocked or the device disappears mid-flight.
    pub truetime_epsilon_ms: Option<u64>,
    /// Optional `/dev/ptpN` path for `Ptp` source. `None` defaults to
    /// `/dev/ptp0` at validation.
    pub truetime_ptp_device: Option<PathBuf>,
    /// Raft compaction loop cadence in seconds. `Some(0)` disables
    /// the loop; `None` uses [`DEFAULT_RAFT_COMPACTION_INTERVAL_SECS`].
    pub raft_compaction_interval_secs: Option<u64>,
    /// Number of most-recent applied entries to keep in the raft log.
    /// `None` uses [`DEFAULT_RAFT_RETAIN_LOG_ENTRIES`].
    pub raft_retain_log_entries: Option<u64>,
    /// MVCC prune loop cadence in seconds. `Some(0)` disables
    /// pruning. `None` uses [`DEFAULT_MVCC_PRUNE_INTERVAL_SECS`].
    pub mvcc_prune_interval_secs: Option<u64>,
    /// MVCC time-travel window in ms. `None` uses
    /// [`DEFAULT_MVCC_MAX_AGE_MS`].
    pub mvcc_max_age_ms: Option<u64>,
    /// Per-entity minimum-version floor. `None` uses
    /// [`DEFAULT_MVCC_MIN_VERSIONS_TO_KEEP`].
    pub mvcc_min_versions_to_keep: Option<u32>,
    /// Idempotency GC cadence in seconds. `Some(0)` disables the
    /// loop; `None` uses [`DEFAULT_IDEMPOTENCY_GC_INTERVAL_SECS`].
    pub idempotency_gc_interval_secs: Option<u64>,
    /// Idempotency claim TTL in milliseconds. `None` uses
    /// [`DEFAULT_IDEMPOTENCY_TTL_MS`].
    pub idempotency_ttl_ms: Option<u64>,
    /// Tombstone GC cadence in seconds. `Some(0)` disables the loop;
    /// `None` uses [`DEFAULT_TOMBSTONE_GC_INTERVAL_SECS`].
    pub tombstone_gc_interval_secs: Option<u64>,
    /// Soft-delete TTL window in milliseconds. `None` uses
    /// [`DEFAULT_SOFT_DELETE_TTL_MS`].
    pub soft_delete_ttl_ms: Option<u64>,
    /// Lock-cleanup loop cadence in seconds. `Some(0)`
    /// disables; `None` uses [`DEFAULT_LOCK_CLEANUP_INTERVAL_SECS`].
    pub lock_cleanup_interval_secs: Option<u64>,
    /// Run a `reconcile_all` lock pass at boot. Defaults
    /// to `true` when unset - straggler locks from a crashed
    /// previous run get cleared even if still inside their nominal
    /// TTL.
    pub lock_cleanup_reconcile_on_boot: Option<bool>,
    /// mTLS: cert / key / CA paths. All three must be set or
    /// none - partial config falls back to insecure with a `validate`
    /// error. `None` everywhere => insecure transport.
    pub tls_cert_path: Option<PathBuf>,
    pub tls_key_path: Option<PathBuf>,
    pub tls_ca_path: Option<PathBuf>,
    /// mTLS: explicit CN allow-list. Empty / unset means
    /// "accept any cert validated by the CA bundle". Useful for
    /// pinning peer identities by their leaf-cert CN.
    #[serde(default)]
    pub tls_expected_cns: Vec<String>,
    /// mTLS dev escape hatch. When `Some(true)` and the three
    /// `tls_*_path` are all unset, transport is insecure - only
    /// suitable for local CI / dev. Production deploys MUST run with
    /// mTLS configured. When `Some(false)` (default in CLI/env) and
    /// no paths set, `validate` errors with a clear message.
    pub tls_insecure: Option<bool>,
}

impl RawConfig {
    /// Load a `RawConfig` from a TOML file.
    pub fn from_file(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).map_err(|source| NodeError::ConfigIo {
            path: path.to_path_buf(),
            source,
        })?;
        toml::from_str(&text).map_err(|source| NodeError::ConfigParse {
            path: path.to_path_buf(),
            source,
        })
    }

    /// Layer `other` on top of `self`. Any `Some` field in `other`
    /// wins; `etcd` is *replaced* (not merged) when `other.etcd` is
    /// non-empty so CLI-provided endpoints fully override file-level
    /// ones instead of accidentally appending.
    #[must_use]
    pub fn overlay(mut self, other: RawConfig) -> Self {
        if other.id.is_some() {
            self.id = other.id;
        }
        if other.data_dir.is_some() {
            self.data_dir = other.data_dir;
        }
        if other.client_addr.is_some() {
            self.client_addr = other.client_addr;
        }
        if other.peer_addr.is_some() {
            self.peer_addr = other.peer_addr;
        }
        if other.advertise_client_addr.is_some() {
            self.advertise_client_addr = other.advertise_client_addr;
        }
        if other.advertise_peer_addr.is_some() {
            self.advertise_peer_addr = other.advertise_peer_addr;
        }
        if other.health_addr.is_some() {
            self.health_addr = other.health_addr;
        }
        if !other.etcd.is_empty() {
            self.etcd = other.etcd;
        }
        if other.deadlock_orchestrator.is_some() {
            self.deadlock_orchestrator = other.deadlock_orchestrator;
        }
        if other.default_isolation.is_some() {
            self.default_isolation = other.default_isolation;
        }
        if other.truetime_source.is_some() {
            self.truetime_source = other.truetime_source;
        }
        if other.truetime_epsilon_ms.is_some() {
            self.truetime_epsilon_ms = other.truetime_epsilon_ms;
        }
        if other.truetime_ptp_device.is_some() {
            self.truetime_ptp_device = other.truetime_ptp_device;
        }
        if other.raft_compaction_interval_secs.is_some() {
            self.raft_compaction_interval_secs = other.raft_compaction_interval_secs;
        }
        if other.raft_retain_log_entries.is_some() {
            self.raft_retain_log_entries = other.raft_retain_log_entries;
        }
        if other.mvcc_prune_interval_secs.is_some() {
            self.mvcc_prune_interval_secs = other.mvcc_prune_interval_secs;
        }
        if other.mvcc_max_age_ms.is_some() {
            self.mvcc_max_age_ms = other.mvcc_max_age_ms;
        }
        if other.mvcc_min_versions_to_keep.is_some() {
            self.mvcc_min_versions_to_keep = other.mvcc_min_versions_to_keep;
        }
        if other.idempotency_gc_interval_secs.is_some() {
            self.idempotency_gc_interval_secs = other.idempotency_gc_interval_secs;
        }
        if other.idempotency_ttl_ms.is_some() {
            self.idempotency_ttl_ms = other.idempotency_ttl_ms;
        }
        if other.tombstone_gc_interval_secs.is_some() {
            self.tombstone_gc_interval_secs = other.tombstone_gc_interval_secs;
        }
        if other.soft_delete_ttl_ms.is_some() {
            self.soft_delete_ttl_ms = other.soft_delete_ttl_ms;
        }
        if other.lock_cleanup_interval_secs.is_some() {
            self.lock_cleanup_interval_secs = other.lock_cleanup_interval_secs;
        }
        if other.lock_cleanup_reconcile_on_boot.is_some() {
            self.lock_cleanup_reconcile_on_boot = other.lock_cleanup_reconcile_on_boot;
        }
        if other.tls_cert_path.is_some() {
            self.tls_cert_path = other.tls_cert_path;
        }
        if other.tls_key_path.is_some() {
            self.tls_key_path = other.tls_key_path;
        }
        if other.tls_ca_path.is_some() {
            self.tls_ca_path = other.tls_ca_path;
        }
        if !other.tls_expected_cns.is_empty() {
            self.tls_expected_cns = other.tls_expected_cns;
        }
        if other.tls_insecure.is_some() {
            self.tls_insecure = other.tls_insecure;
        }
        self
    }
}

impl From<&Cli> for RawConfig {
    fn from(cli: &Cli) -> Self {
        Self {
            id: cli.id,
            data_dir: cli.data_dir.clone(),
            client_addr: cli.client_addr.clone(),
            peer_addr: cli.peer_addr.clone(),
            advertise_client_addr: cli.advertise_client_addr.clone(),
            advertise_peer_addr: cli.advertise_peer_addr.clone(),
            health_addr: cli.health_addr.clone(),
            etcd: cli.etcd.clone(),
            deadlock_orchestrator: cli.deadlock_orchestrator.clone(),
            default_isolation: cli.default_isolation.clone(),
            truetime_source: cli.truetime_source.clone(),
            truetime_epsilon_ms: cli.truetime_epsilon_ms,
            truetime_ptp_device: cli.truetime_ptp_device.clone(),
            raft_compaction_interval_secs: cli.raft_compaction_interval_secs,
            raft_retain_log_entries: cli.raft_retain_log_entries,
            mvcc_prune_interval_secs: cli.mvcc_prune_interval_secs,
            mvcc_max_age_ms: cli.mvcc_max_age_ms,
            mvcc_min_versions_to_keep: cli.mvcc_min_versions_to_keep,
            idempotency_gc_interval_secs: cli.idempotency_gc_interval_secs,
            idempotency_ttl_ms: cli.idempotency_ttl_ms,
            tombstone_gc_interval_secs: cli.tombstone_gc_interval_secs,
            soft_delete_ttl_ms: cli.soft_delete_ttl_ms,
            lock_cleanup_interval_secs: cli.lock_cleanup_interval_secs,
            lock_cleanup_reconcile_on_boot: cli.lock_cleanup_reconcile_on_boot,
            tls_cert_path: cli.tls_cert_path.clone(),
            tls_key_path: cli.tls_key_path.clone(),
            tls_ca_path: cli.tls_ca_path.clone(),
            tls_expected_cns: cli.tls_expected_cns.clone(),
            tls_insecure: cli.insecure,
        }
    }
}

impl NodeConfig {
    /// Build a fully-resolved config from CLI args, loading the TOML
    /// file when `cli.config` is present. Layering order:
    ///   defaults < TOML file < `RHIZOME_DEFAULT_ISOLATION` env <
    ///   CLI flags.
    pub fn resolve(cli: &Cli) -> Result<Self> {
        Self::resolve_from_env(cli, &StdEnv)
    }

    /// Like [`resolve`](Self::resolve), but sources the env layer from
    /// a test-supplied provider. Keeps `resolve` free of
    /// `std::env::var` so unit tests can pin the env without racing
    /// with the ambient process environment.
    pub fn resolve_from_env<E: EnvSource>(cli: &Cli, env: &E) -> Result<Self> {
        let file_layer = match &cli.config {
            Some(path) => RawConfig::from_file(path)?,
            None => RawConfig::default(),
        };
        // Empty env var == not set. An unset-but-exported shell var
        // shouldn't wipe the file-level default or trip validation.
        let env_layer = RawConfig {
            default_isolation: env.get(ENV_DEFAULT_ISOLATION).filter(|v| !v.is_empty()),
            truetime_source: env.get(ENV_TRUETIME_SOURCE).filter(|v| !v.is_empty()),
            truetime_epsilon_ms: env
                .get(ENV_TRUETIME_EPSILON_MS)
                .filter(|v| !v.is_empty())
                .map(|v| {
                    v.parse::<u64>().map_err(|e| {
                        NodeError::InvalidConfig(format!(
                            "{ENV_TRUETIME_EPSILON_MS}='{v}' is not a non-negative integer: {e}"
                        ))
                    })
                })
                .transpose()?,
            ..Default::default()
        };
        let raw = file_layer.overlay(env_layer).overlay(RawConfig::from(cli));
        Self::validate(raw)
    }

    /// Turn a [`RawConfig`] into a fully-resolved [`NodeConfig`] or
    /// reject with a reason that points at the missing / bad field.
    pub fn validate(raw: RawConfig) -> Result<Self> {
        let id = raw
            .id
            .ok_or_else(|| NodeError::InvalidConfig("id is required".into()))?;
        if id == 0 {
            return Err(NodeError::InvalidConfig(
                "id must be non-zero (0 is reserved by raft-rs)".into(),
            ));
        }
        let data_dir = raw
            .data_dir
            .ok_or_else(|| NodeError::InvalidConfig("data_dir is required".into()))?;

        let client_addr = parse_addr_or_default(raw.client_addr.as_deref(), DEFAULT_CLIENT_PORT)?;
        let peer_addr = parse_addr_or_default(raw.peer_addr.as_deref(), DEFAULT_PEER_PORT)?;
        let health_addr = parse_addr_or_default(raw.health_addr.as_deref(), DEFAULT_HEALTH_PORT)?;

        if client_addr == peer_addr {
            return Err(NodeError::InvalidConfig(
                "client_addr and peer_addr must differ".into(),
            ));
        }

        let advertise_client_addr = raw
            .advertise_client_addr
            .unwrap_or_else(|| client_addr.to_string());
        let advertise_peer_addr = raw
            .advertise_peer_addr
            .unwrap_or_else(|| peer_addr.to_string());

        let default_isolation = match raw.default_isolation.as_deref() {
            Some(s) => parse_isolation(s)?,
            None => IsolationLevel::Snapshot,
        };

        let truetime_source = match raw.truetime_source.as_deref() {
            Some(s) => parse_truetime_source(s)?,
            None => TrueTimeSource::Ntp,
        };
        let epsilon_ms = raw
            .truetime_epsilon_ms
            .unwrap_or(DEFAULT_TRUETIME_EPSILON_MS);
        let ptp_device = raw
            .truetime_ptp_device
            .unwrap_or_else(|| PathBuf::from("/dev/ptp0"));
        let truetime = TrueTimeConfig {
            source: truetime_source,
            epsilon_ms,
            ptp_device,
        };

        let raft_compaction = RaftCompactionConfig {
            interval_secs: raw
                .raft_compaction_interval_secs
                .unwrap_or(DEFAULT_RAFT_COMPACTION_INTERVAL_SECS),
            retain_log_entries: raw
                .raft_retain_log_entries
                .unwrap_or(DEFAULT_RAFT_RETAIN_LOG_ENTRIES),
        };

        let mvcc_retention = MvccRetentionConfig {
            interval_secs: raw
                .mvcc_prune_interval_secs
                .unwrap_or(DEFAULT_MVCC_PRUNE_INTERVAL_SECS),
            max_age_ms: raw.mvcc_max_age_ms.unwrap_or(DEFAULT_MVCC_MAX_AGE_MS),
            min_versions_to_keep: raw
                .mvcc_min_versions_to_keep
                .unwrap_or(DEFAULT_MVCC_MIN_VERSIONS_TO_KEEP),
        };

        let idempotency = IdempotencyConfig {
            gc_interval_secs: raw
                .idempotency_gc_interval_secs
                .unwrap_or(DEFAULT_IDEMPOTENCY_GC_INTERVAL_SECS),
            ttl_ms: raw.idempotency_ttl_ms.unwrap_or(DEFAULT_IDEMPOTENCY_TTL_MS),
        };

        let soft_delete = SoftDeleteConfig {
            gc_interval_secs: raw
                .tombstone_gc_interval_secs
                .unwrap_or(DEFAULT_TOMBSTONE_GC_INTERVAL_SECS),
            ttl_ms: raw.soft_delete_ttl_ms.unwrap_or(DEFAULT_SOFT_DELETE_TTL_MS),
        };

        let lock_cleanup = LockCleanupConfig {
            interval_secs: raw
                .lock_cleanup_interval_secs
                .unwrap_or(DEFAULT_LOCK_CLEANUP_INTERVAL_SECS),
            reconcile_on_boot: raw.lock_cleanup_reconcile_on_boot.unwrap_or(true),
        };

        // mTLS resolution. Three valid shapes:
        //   1. all three paths set                    -> mTLS on
        //   2. all three unset, --insecure=true       -> mTLS off (dev)
        //   3. anything else                          -> ConfigError
        // Mode (3) catches both partial-path mistakes and the
        // common omission of either `--insecure` or the cert
        // bundle in production deploys.
        let tls = match (
            raw.tls_cert_path,
            raw.tls_key_path,
            raw.tls_ca_path,
            raw.tls_insecure.unwrap_or(false),
        ) {
            (Some(cert_path), Some(key_path), Some(ca_path), _) => Some(TlsConfig {
                cert_path,
                key_path,
                ca_path,
                expected_cns: raw.tls_expected_cns.into_iter().collect(),
            }),
            (None, None, None, true) => None,
            (None, None, None, false) => {
                return Err(NodeError::InvalidConfig(
                    "no TLS material configured and --insecure not set; \
                     either pass --tls-cert/--tls-key/--tls-ca or opt out with --insecure"
                        .to_string(),
                ));
            }
            _ => {
                return Err(NodeError::InvalidConfig(
                    "TLS config is partial: --tls-cert, --tls-key, --tls-ca must all be set together"
                        .to_string(),
                ));
            }
        };

        Ok(Self {
            id,
            data_dir,
            client_addr,
            peer_addr,
            health_addr,
            advertise_client_addr,
            advertise_peer_addr,
            etcd: raw.etcd,
            deadlock_orchestrator: raw.deadlock_orchestrator,
            default_isolation,
            truetime,
            raft_compaction,
            mvcc_retention,
            idempotency,
            soft_delete,
            lock_cleanup,
            tls,
        })
    }
}

/// Parse a human-readable `TrueTime` source name into [`TrueTimeSource`].
/// Accepts `ntp`, `ptp`, `mock` (case-insensitive). `_` and `-` are
/// folded out so `True_Time`-style aliases just work.
pub fn parse_truetime_source(raw: &str) -> Result<TrueTimeSource> {
    let normalised = raw.trim().to_ascii_lowercase().replace(['_', '-'], "");
    match normalised.as_str() {
        "ntp" => Ok(TrueTimeSource::Ntp),
        "ptp" => Ok(TrueTimeSource::Ptp),
        "mock" => Ok(TrueTimeSource::Mock),
        other => Err(NodeError::InvalidConfig(format!(
            "invalid truetime source '{other}': expected ntp | ptp | mock",
        ))),
    }
}

/// Parse a human-readable isolation-level name into the enum used by
/// [`transaxxxtion`]. Accepts `read-committed`, `snapshot`, and
/// `serializable` (case-insensitive, `_` treated as `-`). Anything
/// else is surfaced as `InvalidConfig`.
pub fn parse_isolation(raw: &str) -> Result<IsolationLevel> {
    let normalised = raw.trim().to_ascii_lowercase().replace('_', "-");
    match normalised.as_str() {
        "read-committed" => Ok(IsolationLevel::ReadCommitted),
        "snapshot" => Ok(IsolationLevel::Snapshot),
        "serializable" => Ok(IsolationLevel::Serializable),
        other => Err(NodeError::InvalidConfig(format!(
            "invalid default_isolation '{other}': expected read-committed | snapshot | serializable",
        ))),
    }
}

/// Minimal env-var reader. Implemented by [`StdEnv`] for production
/// and a test helper for deterministic unit coverage - the real
/// process env is too noisy for asserting precedence chains.
pub trait EnvSource {
    fn get(&self, key: &str) -> Option<String>;
}

/// Standard-library-backed [`EnvSource`]. Returns `None` if the var
/// is absent or empty - an empty env-var is indistinguishable from
/// "no override" in practice and would otherwise short-circuit the
/// parser with an empty-string error.
pub struct StdEnv;

impl EnvSource for StdEnv {
    fn get(&self, key: &str) -> Option<String> {
        match std::env::var(key) {
            Ok(v) if !v.is_empty() => Some(v),
            _ => None,
        }
    }
}

fn parse_addr_or_default(raw: Option<&str>, default_port: u16) -> Result<SocketAddr> {
    match raw {
        Some(s) => s
            .parse::<SocketAddr>()
            .map_err(|e| NodeError::InvalidConfig(format!("invalid socket addr '{s}': {e}"))),
        None => Ok(SocketAddr::from(([0, 0, 0, 0], default_port))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn cli_with_minimum(id: u64, data_dir: &Path) -> Cli {
        Cli {
            config: None,
            id: Some(id),
            data_dir: Some(data_dir.to_path_buf()),
            peer_addr: None,
            client_addr: None,
            advertise_peer_addr: None,
            advertise_client_addr: None,
            health_addr: None,
            etcd: vec![],
            deadlock_orchestrator: None,
            default_isolation: None,
            truetime_source: None,
            truetime_epsilon_ms: None,
            truetime_ptp_device: None,
            raft_compaction_interval_secs: None,
            raft_retain_log_entries: None,
            mvcc_prune_interval_secs: None,
            mvcc_max_age_ms: None,
            mvcc_min_versions_to_keep: None,
            idempotency_gc_interval_secs: None,
            idempotency_ttl_ms: None,
            tombstone_gc_interval_secs: None,
            soft_delete_ttl_ms: None,
            lock_cleanup_interval_secs: None,
            lock_cleanup_reconcile_on_boot: None,
            tls_cert_path: None,
            tls_key_path: None,
            tls_ca_path: None,
            tls_expected_cns: vec![],
            insecure: Some(true),
        }
    }

    /// Test-only env backing map with a shared `HashMap`. Used to pin
    /// `RHIZOME_DEFAULT_ISOLATION` deterministically.
    struct MapEnv(std::collections::HashMap<String, String>);
    impl EnvSource for MapEnv {
        fn get(&self, key: &str) -> Option<String> {
            self.0.get(key).cloned()
        }
    }
    fn env_with(pairs: &[(&str, &str)]) -> MapEnv {
        MapEnv(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        )
    }

    #[test]
    fn missing_id_is_rejected() {
        let raw = RawConfig {
            data_dir: Some(PathBuf::from("/tmp/x")),
            ..Default::default()
        };
        let err = NodeConfig::validate(raw).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(_)));
    }

    #[test]
    fn zero_id_is_rejected() {
        let raw = RawConfig {
            id: Some(0),
            data_dir: Some(PathBuf::from("/tmp/x")),
            ..Default::default()
        };
        let err = NodeConfig::validate(raw).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(msg) if msg.contains("non-zero")));
    }

    #[test]
    fn missing_data_dir_is_rejected() {
        let raw = RawConfig {
            id: Some(1),
            ..Default::default()
        };
        let err = NodeConfig::validate(raw).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(_)));
    }

    #[test]
    fn defaults_applied_when_addrs_unset() {
        let raw = RawConfig {
            id: Some(1),
            data_dir: Some(PathBuf::from("/tmp/x")),
            tls_insecure: Some(true),
            ..Default::default()
        };
        let cfg = NodeConfig::validate(raw).unwrap();
        assert_eq!(cfg.client_addr.port(), DEFAULT_CLIENT_PORT);
        assert_eq!(cfg.peer_addr.port(), DEFAULT_PEER_PORT);
        assert_eq!(cfg.health_addr.port(), DEFAULT_HEALTH_PORT);
    }

    #[test]
    fn bad_socket_addr_is_rejected() {
        let raw = RawConfig {
            id: Some(1),
            data_dir: Some(PathBuf::from("/tmp/x")),
            client_addr: Some("not-a-socket".into()),
            ..Default::default()
        };
        let err = NodeConfig::validate(raw).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(msg) if msg.contains("not-a-socket")));
    }

    #[test]
    fn matching_client_and_peer_addr_is_rejected() {
        let raw = RawConfig {
            id: Some(1),
            data_dir: Some(PathBuf::from("/tmp/x")),
            client_addr: Some("127.0.0.1:9000".into()),
            peer_addr: Some("127.0.0.1:9000".into()),
            ..Default::default()
        };
        let err = NodeConfig::validate(raw).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(msg) if msg.contains("must differ")));
    }

    #[test]
    fn cli_overlay_wins_over_file() {
        let file = RawConfig {
            id: Some(7),
            data_dir: Some(PathBuf::from("/from/file")),
            client_addr: Some("127.0.0.1:1111".into()),
            ..Default::default()
        };
        let cli = RawConfig {
            client_addr: Some("127.0.0.1:2222".into()),
            ..Default::default()
        };
        let merged = file.overlay(cli);
        assert_eq!(merged.id, Some(7));
        assert_eq!(merged.client_addr.as_deref(), Some("127.0.0.1:2222"));
    }

    #[test]
    fn etcd_overlay_replaces_rather_than_merges() {
        let file = RawConfig {
            etcd: vec!["a:1".into(), "b:2".into()],
            ..Default::default()
        };
        let cli = RawConfig {
            etcd: vec!["c:3".into()],
            ..Default::default()
        };
        let merged = file.overlay(cli);
        assert_eq!(merged.etcd, vec!["c:3".to_string()]);
    }

    #[test]
    fn empty_cli_etcd_does_not_clear_file_etcd() {
        let file = RawConfig {
            etcd: vec!["a:1".into()],
            ..Default::default()
        };
        let cli = RawConfig::default();
        let merged = file.overlay(cli);
        assert_eq!(merged.etcd, vec!["a:1".to_string()]);
    }

    #[test]
    fn resolve_end_to_end_from_cli_only() {
        let tmp = tempfile::tempdir().unwrap();
        let cli = cli_with_minimum(42, tmp.path());
        let cfg = NodeConfig::resolve(&cli).unwrap();
        assert_eq!(cfg.id, 42);
        assert_eq!(cfg.data_dir, tmp.path());
    }

    #[test]
    fn resolve_end_to_end_from_file_plus_cli_override() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_path = tmp.path().join("rhizome.toml");
        let mut f = fs::File::create(&cfg_path).unwrap();
        writeln!(
            f,
            r#"id = 9
data_dir = "/tmp/rhizome-from-file"
client_addr = "127.0.0.1:1111"
etcd = ["a:1"]
"#,
        )
        .unwrap();

        let cli = Cli {
            config: Some(cfg_path),
            id: None,
            data_dir: None,
            client_addr: Some("127.0.0.1:2222".into()),
            peer_addr: None,
            advertise_client_addr: None,
            advertise_peer_addr: None,
            health_addr: None,
            etcd: vec![],
            deadlock_orchestrator: None,
            default_isolation: None,
            truetime_source: None,
            truetime_epsilon_ms: None,
            truetime_ptp_device: None,
            raft_compaction_interval_secs: None,
            raft_retain_log_entries: None,
            mvcc_prune_interval_secs: None,
            mvcc_max_age_ms: None,
            mvcc_min_versions_to_keep: None,
            idempotency_gc_interval_secs: None,
            idempotency_ttl_ms: None,
            tombstone_gc_interval_secs: None,
            soft_delete_ttl_ms: None,
            lock_cleanup_interval_secs: None,
            lock_cleanup_reconcile_on_boot: None,
            tls_cert_path: None,
            tls_key_path: None,
            tls_ca_path: None,
            tls_expected_cns: vec![],
            insecure: Some(true),
        };
        let cfg = NodeConfig::resolve(&cli).unwrap();
        assert_eq!(cfg.id, 9);
        assert_eq!(cfg.client_addr.to_string(), "127.0.0.1:2222");
        assert_eq!(cfg.etcd, vec!["a:1".to_string()]);
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/rhizome-from-file"));
    }

    #[test]
    fn default_isolation_defaults_to_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let cli = cli_with_minimum(42, tmp.path());
        // Use an empty env provider so the test is hermetic - the
        // process may be run with `RHIZOME_DEFAULT_ISOLATION` set.
        let cfg = NodeConfig::resolve_from_env(&cli, &env_with(&[])).unwrap();
        assert_eq!(cfg.default_isolation, IsolationLevel::Snapshot);
    }

    #[test]
    fn default_isolation_cli_overrides_everything() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cli = cli_with_minimum(1, tmp.path());
        cli.default_isolation = Some("serializable".into());
        let env = env_with(&[(ENV_DEFAULT_ISOLATION, "read-committed")]);
        let cfg = NodeConfig::resolve_from_env(&cli, &env).unwrap();
        assert_eq!(cfg.default_isolation, IsolationLevel::Serializable);
    }

    #[test]
    fn default_isolation_env_wins_over_file() {
        // env must override a file-level setting, but lose to CLI.
        let tmp = tempfile::tempdir().unwrap();
        let cfg_path = tmp.path().join("rhizome.toml");
        let mut f = fs::File::create(&cfg_path).unwrap();
        writeln!(
            f,
            r#"id = 1
data_dir = "/tmp/x"
default_isolation = "read-committed"
"#,
        )
        .unwrap();
        let cli = Cli {
            config: Some(cfg_path),
            id: None,
            data_dir: None,
            client_addr: None,
            peer_addr: None,
            advertise_client_addr: None,
            advertise_peer_addr: None,
            health_addr: None,
            etcd: vec![],
            deadlock_orchestrator: None,
            default_isolation: None,
            truetime_source: None,
            truetime_epsilon_ms: None,
            truetime_ptp_device: None,
            raft_compaction_interval_secs: None,
            raft_retain_log_entries: None,
            mvcc_prune_interval_secs: None,
            mvcc_max_age_ms: None,
            mvcc_min_versions_to_keep: None,
            idempotency_gc_interval_secs: None,
            idempotency_ttl_ms: None,
            tombstone_gc_interval_secs: None,
            soft_delete_ttl_ms: None,
            lock_cleanup_interval_secs: None,
            lock_cleanup_reconcile_on_boot: None,
            tls_cert_path: None,
            tls_key_path: None,
            tls_ca_path: None,
            tls_expected_cns: vec![],
            insecure: Some(true),
        };
        let env = env_with(&[(ENV_DEFAULT_ISOLATION, "serializable")]);
        let cfg = NodeConfig::resolve_from_env(&cli, &env).unwrap();
        assert_eq!(cfg.default_isolation, IsolationLevel::Serializable);
    }

    #[test]
    fn default_isolation_rejects_garbage() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cli = cli_with_minimum(1, tmp.path());
        cli.default_isolation = Some("yolo".into());
        let err = NodeConfig::resolve_from_env(&cli, &env_with(&[])).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(msg) if msg.contains("yolo")));
    }

    #[test]
    fn parse_isolation_is_case_insensitive_and_accepts_underscores() {
        assert_eq!(
            parse_isolation("SERIALIZABLE").unwrap(),
            IsolationLevel::Serializable
        );
        assert_eq!(
            parse_isolation("read_committed").unwrap(),
            IsolationLevel::ReadCommitted
        );
        assert_eq!(
            parse_isolation("  Snapshot ").unwrap(),
            IsolationLevel::Snapshot
        );
    }

    #[test]
    fn empty_env_default_isolation_does_not_override() {
        // Empty env var must behave like "not set" - otherwise an
        // unset but exported var on the shell would spuriously fail
        // validation with an "empty" error.
        let tmp = tempfile::tempdir().unwrap();
        let cli = cli_with_minimum(1, tmp.path());
        let env = env_with(&[(ENV_DEFAULT_ISOLATION, "")]);
        let cfg = NodeConfig::resolve_from_env(&cli, &env).unwrap();
        assert_eq!(cfg.default_isolation, IsolationLevel::Snapshot);
    }

    #[test]
    fn missing_config_file_errors_cleanly() {
        let cli = Cli {
            config: Some(PathBuf::from("/definitely/does/not/exist.toml")),
            id: Some(1),
            data_dir: Some(PathBuf::from("/tmp/x")),
            client_addr: None,
            peer_addr: None,
            advertise_client_addr: None,
            advertise_peer_addr: None,
            health_addr: None,
            etcd: vec![],
            deadlock_orchestrator: None,
            default_isolation: None,
            truetime_source: None,
            truetime_epsilon_ms: None,
            truetime_ptp_device: None,
            raft_compaction_interval_secs: None,
            raft_retain_log_entries: None,
            mvcc_prune_interval_secs: None,
            mvcc_max_age_ms: None,
            mvcc_min_versions_to_keep: None,
            idempotency_gc_interval_secs: None,
            idempotency_ttl_ms: None,
            tombstone_gc_interval_secs: None,
            soft_delete_ttl_ms: None,
            lock_cleanup_interval_secs: None,
            lock_cleanup_reconcile_on_boot: None,
            tls_cert_path: None,
            tls_key_path: None,
            tls_ca_path: None,
            tls_expected_cns: vec![],
            insecure: Some(true),
        };
        let err = NodeConfig::resolve(&cli).unwrap_err();
        assert!(matches!(err, NodeError::ConfigIo { .. }));
    }

    // -------------------- TrueTime config --------------------

    #[test]
    fn truetime_defaults_to_ntp_with_seven_ms() {
        let tmp = tempfile::tempdir().unwrap();
        let cli = cli_with_minimum(1, tmp.path());
        let cfg = NodeConfig::resolve_from_env(&cli, &env_with(&[])).unwrap();
        assert_eq!(cfg.truetime.source, TrueTimeSource::Ntp);
        assert_eq!(cfg.truetime.epsilon_ms, DEFAULT_TRUETIME_EPSILON_MS);
        assert_eq!(cfg.truetime.ptp_device, PathBuf::from("/dev/ptp0"));
    }

    #[test]
    fn truetime_cli_overrides_everything() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cli = cli_with_minimum(1, tmp.path());
        cli.truetime_source = Some("ptp".into());
        cli.truetime_epsilon_ms = Some(1);
        cli.truetime_ptp_device = Some(PathBuf::from("/dev/ptp1"));
        // env is intentionally inconsistent - CLI must win across all
        // three fields, not just the one parse_truetime_source() reads.
        let env = env_with(&[
            (ENV_TRUETIME_SOURCE, "mock"),
            (ENV_TRUETIME_EPSILON_MS, "999"),
        ]);
        let cfg = NodeConfig::resolve_from_env(&cli, &env).unwrap();
        assert_eq!(cfg.truetime.source, TrueTimeSource::Ptp);
        assert_eq!(cfg.truetime.epsilon_ms, 1);
        assert_eq!(cfg.truetime.ptp_device, PathBuf::from("/dev/ptp1"));
    }

    #[test]
    fn truetime_env_wins_over_file() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_path = tmp.path().join("rhizome.toml");
        let mut f = fs::File::create(&cfg_path).unwrap();
        writeln!(
            f,
            r#"id = 1
data_dir = "/tmp/x"
truetime_source = "ntp"
truetime_epsilon_ms = 50
"#,
        )
        .unwrap();
        let mut cli = cli_with_minimum(1, tmp.path());
        cli.config = Some(cfg_path);
        let env = env_with(&[
            (ENV_TRUETIME_SOURCE, "mock"),
            (ENV_TRUETIME_EPSILON_MS, "3"),
        ]);
        let cfg = NodeConfig::resolve_from_env(&cli, &env).unwrap();
        assert_eq!(cfg.truetime.source, TrueTimeSource::Mock);
        assert_eq!(cfg.truetime.epsilon_ms, 3);
    }

    #[test]
    fn truetime_source_rejects_garbage() {
        let tmp = tempfile::tempdir().unwrap();
        let mut cli = cli_with_minimum(1, tmp.path());
        cli.truetime_source = Some("atomic-cesium".into());
        let err = NodeConfig::resolve_from_env(&cli, &env_with(&[])).unwrap_err();
        assert!(matches!(err, NodeError::InvalidConfig(msg) if msg.contains("atomic")));
    }

    #[test]
    fn truetime_epsilon_env_rejects_non_integer() {
        let tmp = tempfile::tempdir().unwrap();
        let cli = cli_with_minimum(1, tmp.path());
        let env = env_with(&[(ENV_TRUETIME_EPSILON_MS, "definitely-not-a-number")]);
        let err = NodeConfig::resolve_from_env(&cli, &env).unwrap_err();
        assert!(
            matches!(err, NodeError::InvalidConfig(msg) if msg.contains("definitely-not-a-number"))
        );
    }

    #[test]
    fn parse_truetime_source_is_case_and_separator_insensitive() {
        assert_eq!(parse_truetime_source("NTP").unwrap(), TrueTimeSource::Ntp);
        assert_eq!(parse_truetime_source("Ptp").unwrap(), TrueTimeSource::Ptp);
        assert_eq!(parse_truetime_source("MOCK").unwrap(), TrueTimeSource::Mock);
        assert_eq!(
            parse_truetime_source(" True_Time ")
                .unwrap_err()
                .to_string(),
            "invalid config: invalid truetime source 'truetime': expected ntp | ptp | mock"
        );
    }
}
