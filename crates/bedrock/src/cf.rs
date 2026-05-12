//! Column family layout for the bedrock engine.
//!
//! Every logical index lives in its own CF so we can tune them
//! independently (compression, bloom filters, block cache) and so
//! that iterators never need to filter out foreign keys.
//!
//! | CF name     | Key                                       | Value           |
//! |-------------|-------------------------------------------|-----------------|
//! | `vertices`      | `id:u64 BE`                               | `Vertex` proto  |
//! | `edges_out`     | `[from:8][et_len:2][et_bytes][to:8]`      | `Edge` proto    |
//! | `edges_in`      | `[to:8][et_len:2][et_bytes][from:8]`      | `Edge` proto    |
//! | `vectors`       | `id:u64 BE`                               | packed f32s     |
//! | `raft_log`      | `[group:4][index:8]` BE                   | raft entry bytes|
//! | `raft_meta`     | opaque                                    | hard state bytes|
//! | `mvcc_vertices` | `[id:8][ts:12]` BE                        | `tag`+`Vertex`  |
//! | `mvcc_edges`    | `[from:8][et_len:2][et][to:8][ts:12]` BE  | `tag`+`Edge`    |
//! | `mvcc_edges_in` | `[to:8][et_len:2][et][from:8][ts:12]` BE  | `tag`+`Edge`    |
//! | `tombstone`     | `[kind:1][entity_identity]`               | `TombstoneRow`  |
//! | `idempotency`   | opaque bytes (caller-chosen key)          | `[claimed:12][expires:12]` HLC BE |
//! | `lock`          | `[kind:1][entity_identity]`               | `LockMeta`      |
//! | `write`         | `[kind:1][entity_identity][commit_ts:12]` | `WriteMeta`     |
//! | `metastore`     | `prefix[/key]`                            | JSON-encoded value |
//! | `engine_meta`   | `__bedrock/<topic>/...` UTF-8             | opaque (often empty marker) |
//!
//! `metastore` is the backing store for the metastore raft group's
//! state machine (ADR-005, ADR-007 L2). Keys are UTF-8 paths
//! (`/control/leader`, `/control/deadlock/wait/{shard_id}`,
//! `/control/deadlock/aborts/{tx_id}` - the `/control/*` prefix refers
//! to the Kotlin control-plane's *logical* namespace, not this CF);
//! values are JSON-encoded payloads with absolute expiry (`expire_ms`)
//! embedded. Only the `rhizome-metastore` binary's state machine
//! touches this CF; `rhizome-node` opens the CF but never writes to it.
//! See `rhizome_metastore::codec` for the codec.
//!
//! `mvcc_vertices` / `mvcc_edges` / `mvcc_edges_in` are versioned
//! companions to `vertices` / `edges_out` / `edges_in`: every
//! committed mutation writes a new row keyed by `(entity, hlc)` so
//! readers can do `seek_for_prev` at a snapshot timestamp and get
//! the last-visible value. The live materialised views (`vertices`,
//! `edges_out`, `edges_in`) stay as always-latest projections
//! written alongside the MVCC row in the same atomic batch. Value
//! byte is the tag (`0x00` tombstone, `0x01` live record); see
//! `crate::mvcc` for the full codec.
//!
//! `mvcc_edges_in` is the `to`-keyed mirror of `mvcc_edges`. Without
//! it, snapshot scans of incoming edges (`scan_in_edges_at(to, ts)`)
//! cannot use a prefix-iterator, because `mvcc_edges` is keyed by
//! `from`. The mirror's invariant: every write to `mvcc_edges` for
//! identity `(from, et, to)` is paired with a write to
//! `mvcc_edges_in` for the same identity, in the same atomic
//! `WriteBatch`, with byte-identical value.
//!
//! `tombstone` records soft-deletes with a TTL - `restore` works within
//! the window, `purge_expired_tombstones` cleans the CF beyond it.
//! See `crate::soft_delete`.
//!
//! `idempotency` stores check-and-set markers for at-most-once command
//! processing. See `crate::idempotency`.
//!
//! `lock` and `write` together form the Percolator-style coordination
//! substrate for multi-shard transactions. `lock` holds at
//! most one in-flight lock per entity - the prepare phase of 2PC
//! writes it, commit/abort removes it. `write` holds commit records
//! keyed by `commit_ts`, letting a reader that encounters an orphaned
//! lock probe the primary shard to learn whether the tx committed.
//! See `crate::lock` / `crate::write_col` for the full codec.
//!
//! `engine_meta` is a strictly **engine-local** namespace for
//! Bedrock's own bookkeeping - schema migration cookies, one-shot
//! backfill markers, format version pins, etc. Keys live under the
//! reserved `__bedrock/` prefix; values are opaque (often empty).
//! It is **not** replicated through any raft group - every node
//! carries its own copy. This separation matters because
//! `metastore` *is* raft-replicated, and a direct write into it
//! from outside the raft state machine would diverge replicas.

use rocksdb::{BlockBasedOptions, ColumnFamilyDescriptor, Options, SliceTransform};

pub const CF_VERTICES: &str = "vertices";
pub const CF_EDGES_OUT: &str = "edges_out";
pub const CF_EDGES_IN: &str = "edges_in";
pub const CF_VECTORS: &str = "vectors";
pub const CF_RAFT_LOG: &str = "raft_log";
pub const CF_RAFT_META: &str = "raft_meta";
pub const CF_MVCC_VERTICES: &str = "mvcc_vertices";
pub const CF_MVCC_EDGES: &str = "mvcc_edges";
pub const CF_MVCC_EDGES_IN: &str = "mvcc_edges_in";
pub const CF_TOMBSTONE: &str = "tombstone";
pub const CF_IDEMPOTENCY: &str = "idempotency";
pub const CF_LOCK: &str = "lock";
pub const CF_WRITE: &str = "write";
pub const CF_METASTORE: &str = "metastore";
pub const CF_ENGINE_META: &str = "engine_meta";

pub const ALL_CFS: &[&str] = &[
    CF_VERTICES,
    CF_EDGES_OUT,
    CF_EDGES_IN,
    CF_VECTORS,
    CF_RAFT_LOG,
    CF_RAFT_META,
    CF_MVCC_VERTICES,
    CF_MVCC_EDGES,
    CF_MVCC_EDGES_IN,
    CF_TOMBSTONE,
    CF_IDEMPOTENCY,
    CF_LOCK,
    CF_WRITE,
    CF_METASTORE,
    CF_ENGINE_META,
];

/// Build CF descriptors with per-CF tuning.
///
/// **Edge CFs** (`CF_EDGES_OUT`, `CF_EDGES_IN`, `CF_MVCC_EDGES`,
/// `CF_MVCC_EDGES_IN`) opt into prefix-bloom filtering on the leading
/// 8-byte anchor (`u64 BE` `from` for OUT-keyed, `to` for IN-keyed).
/// Every read path hits these CFs through one of three patterns -
/// `Seek(anchor)` + forward iterate (`scan_*_edges`,
/// `scan_*_edges_at`), `seek_for_prev` inside a single identity
/// (`get_edge_at`), or full cross-prefix sweep (backfill, retention
/// prune, bulk export). The first two benefit from prefix bloom on
/// sparse-anchor lookups (`RocksDB` skips SSTs that hold no row for the
/// queried `u64`); the third is exactly what `BedrockEngine::full_iterator_cf`
/// is for, since prefix-bin iteration would otherwise stop at the
/// first 8-byte boundary. **Whole-key bloom is disabled** - we never
/// `Get` an edge by its full composite key, so the whole-key filter
/// would just burn cache.
///
/// Other CFs keep the default `Options` (no prefix extractor, default
/// whole-key bloom on point-lookup CFs). The 8-byte anchor invariant
/// is load-bearing - if the key codec ever stops starting with
/// `u64::to_be_bytes()`, this prefix extractor must move with it.
#[must_use]
pub fn descriptors() -> Vec<ColumnFamilyDescriptor> {
    ALL_CFS
        .iter()
        .map(|name| {
            let opts = if is_anchor_prefixed_edge_cf(name) {
                edge_cf_options()
            } else {
                Options::default()
            };
            ColumnFamilyDescriptor::new(*name, opts)
        })
        .collect()
}

/// CFs whose key starts with `u64 BE` anchor (`from` for OUT, `to`
/// for IN) - the four edge CFs that share the same 8-byte prefix
/// extractor.
fn is_anchor_prefixed_edge_cf(name: &str) -> bool {
    matches!(
        name,
        CF_EDGES_OUT | CF_EDGES_IN | CF_MVCC_EDGES | CF_MVCC_EDGES_IN
    )
}

/// `Options` for a CF whose key starts with an 8-byte anchor:
/// prefix-bloom on the anchor, whole-key bloom off, memtable
/// prefix-bloom enabled. See `descriptors` for the rationale.
///
/// 10 bit/key gives ~1% false-positive rate, the standard
/// price/quality knee. The ratio for memtable bloom is 10% of the
/// memtable size, which keeps the build cost trivial during writes.
fn edge_cf_options() -> Options {
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_whole_key_filtering(false);
    // route filter + index blocks through the block
    // cache so they share the same memory budget as data blocks
    // (rocksdb default is to keep them statically loaded outside
    // the cache, which neither sets a ceiling on memory nor
    // gives us visibility into actual usage). Empirically this is
    // also what makes `BlockCacheFilter*` tickers tick, which is
    // how `prefix_bloom_actually_consulted_on_edge_cf` proves the
    // filter is real.
    block_opts.set_cache_index_and_filter_blocks(true);

    let mut opts = Options::default();
    opts.set_prefix_extractor(SliceTransform::create_fixed_prefix(8));
    opts.set_block_based_table_factory(&block_opts);
    opts.set_memtable_prefix_bloom_ratio(0.1);
    opts
}
