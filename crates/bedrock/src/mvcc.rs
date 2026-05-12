//! MVCC - multi-version reads and writes over `bedrock`.
//!
//! Every mutation of a vertex or edge lands in a versioned column
//! family keyed by `(entity, hlc)`. A reader picks the visible
//! version with `seek_for_prev(entity, snapshot_ts)` - which is how
//! the time-travel read API is served from storage.
//!
//! # Key layouts
//!
//! | CF | Key | Value |
//! |----|-----|-------|
//! | `mvcc_vertices` | `[id:8][ts:12]` (20 B)                                 | `[tag:1][Vertex proto]` |
//! | `mvcc_edges`    | `[from:8][et_len:2][et_bytes][to:8][ts:12]` (20+et B)  | `[tag:1][Edge proto]`   |
//! | `mvcc_edges_in` | `[to:8][et_len:2][et_bytes][from:8][ts:12]` (20+et B)  | `[tag:1][Edge proto]`   |
//!
//! The 12-byte timestamp is `Hlc::encode()` - big-endian
//! `(physical, logical)`, so lexicographic `RocksDB` ordering matches
//! numeric ordering of `(entity, hlc)` and every version of one entity
//! lives in a contiguous range.
//!
//! # Value layout
//!
//! `[tag:1][payload]`:
//!   * `TAG_LIVE (0x01)` -> `payload` is a prost-encoded `Vertex`/`Edge`.
//!   * `TAG_TOMBSTONE (0x00)` -> `payload` is empty; the entity was
//!     deleted at this timestamp. Snapshot reads must return `None`
//!     when the newest visible row is a tombstone.
//!
//! # Retention
//!
//! [`MvccRetention`] plus [`BedrockEngine::prune_mvcc_before`] drop
//! history older than a watermark. The `rhizome-node` background
//! `spawn_mvcc_retention` loop drives the prune on a cadence;
//! a deeper `RocksDB` compaction-filter wiring would let pruning
//! happen incrementally during compactions instead of via a separate
//! sweep, but that is a perf-only optimisation; the manual prune here
//! is correct, deterministic, and bounded in cost.

use std::collections::BTreeMap;

use prost::Message;
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Edge, Vertex};
use rocksdb::{ColumnFamily, IteratorMode, WriteBatch};

use crate::engine::BedrockEngine;
use crate::error::{BedrockError, Result};

const ID_LEN: usize = 8;
const HLC_LEN: usize = 12;
const U16_LEN: usize = 2;

/// Length of a versioned vertex key: 8-byte id + 12-byte HLC.
pub const VERTEX_MVCC_KEY_LEN: usize = ID_LEN + HLC_LEN;

const TAG_TOMBSTONE: u8 = 0x00;
const TAG_LIVE: u8 = 0x01;

// ---------------------------------------------------------------
// Vertex MVCC
// ---------------------------------------------------------------

/// Encode the MVCC key for vertex `(id, ts)`.
#[must_use]
pub fn vertex_mvcc_key(id: u64, ts: Hlc) -> [u8; VERTEX_MVCC_KEY_LEN] {
    let mut out = [0u8; VERTEX_MVCC_KEY_LEN];
    out[0..ID_LEN].copy_from_slice(&id.to_be_bytes());
    out[ID_LEN..].copy_from_slice(&ts.encode());
    out
}

/// 8-byte prefix containing every version of vertex `id`.
#[must_use]
pub fn vertex_id_prefix(id: u64) -> [u8; ID_LEN] {
    id.to_be_bytes()
}

/// Decode `[id:8][ts:12]` back into `(id, Hlc)`.
pub fn decode_vertex_mvcc_key(bytes: &[u8]) -> Result<(u64, Hlc)> {
    if bytes.len() != VERTEX_MVCC_KEY_LEN {
        return Err(BedrockError::InvalidKey(format!(
            "mvcc vertex key must be {VERTEX_MVCC_KEY_LEN} bytes, got {}",
            bytes.len()
        )));
    }
    let id = u64::from_be_bytes(bytes[0..ID_LEN].try_into().unwrap());
    let hlc_bytes: [u8; HLC_LEN] = bytes[ID_LEN..].try_into().unwrap();
    Ok((id, Hlc::decode(hlc_bytes)))
}

/// Encode a tagged vertex value. `None` -> tombstone.
#[must_use]
pub fn encode_vertex_value(vertex: Option<&Vertex>) -> Vec<u8> {
    match vertex {
        None => vec![TAG_TOMBSTONE],
        Some(v) => {
            let mut out = Vec::with_capacity(1 + v.encoded_len());
            out.push(TAG_LIVE);
            // `Vec::encode` only fails on an OOM-grade `BufMut` error,
            // which `Vec<u8>` cannot produce - hence `unwrap`.
            v.encode(&mut out).unwrap();
            out
        }
    }
}

/// Decode a tagged vertex value. Returns `Ok(None)` for a tombstone.
pub fn decode_vertex_value(bytes: &[u8]) -> Result<Option<Vertex>> {
    match bytes.first() {
        Some(&TAG_TOMBSTONE) if bytes.len() == 1 => Ok(None),
        Some(&TAG_LIVE) => Vertex::decode(&bytes[1..]).map(Some).map_err(Into::into),
        Some(&tag) => Err(BedrockError::InvalidValue(format!(
            "unknown mvcc vertex value tag 0x{tag:02x}"
        ))),
        None => Err(BedrockError::InvalidValue("empty mvcc vertex value".into())),
    }
}

/// Write a version of vertex `id` at `ts`. `vertex = None` records a
/// tombstone - the vertex is deleted at this timestamp.
pub fn put_versioned_vertex(
    engine: &BedrockEngine,
    id: u64,
    ts: Hlc,
    vertex: Option<&Vertex>,
) -> Result<()> {
    let cf = engine.cf_mvcc_vertices()?;
    let key = vertex_mvcc_key(id, ts);
    let value = encode_vertex_value(vertex);
    engine.inner_db().put_cf(cf, key, value)?;
    Ok(())
}

/// Snapshot read: the version of vertex `id` visible at `tx_ts`.
/// Returns `Ok(None)` if there is no version `<= tx_ts`, or if the
/// newest such version is a tombstone.
pub fn get_vertex_at(engine: &BedrockEngine, id: u64, tx_ts: Hlc) -> Result<Option<Vertex>> {
    let cf = engine.cf_mvcc_vertices()?;
    seek_for_prev_within_prefix(
        engine,
        cf,
        &vertex_id_prefix(id),
        &vertex_mvcc_key(id, tx_ts),
    )?
    .map(|bytes| decode_vertex_value(&bytes))
    .transpose()
    .map(Option::flatten)
}

// ---------------------------------------------------------------
// Edge MVCC
// ---------------------------------------------------------------

/// Identity portion of an MVCC edge key (`[from:8][et_len:2][et][to:8]`).
/// Versions of the same edge share this prefix, so `seek_for_prev`
/// lookups are bounded by it.
pub fn edge_identity_prefix(from: u64, edge_type: &str, to: u64) -> Result<Vec<u8>> {
    let et_len = u16_len(edge_type)?;
    let mut out = Vec::with_capacity(ID_LEN + U16_LEN + edge_type.len() + ID_LEN);
    out.extend_from_slice(&from.to_be_bytes());
    out.extend_from_slice(&et_len.to_be_bytes());
    out.extend_from_slice(edge_type.as_bytes());
    out.extend_from_slice(&to.to_be_bytes());
    Ok(out)
}

/// Encode the MVCC key for edge `(from, edge_type, to, ts)`.
pub fn edge_mvcc_key(from: u64, edge_type: &str, to: u64, ts: Hlc) -> Result<Vec<u8>> {
    let mut out = edge_identity_prefix(from, edge_type, to)?;
    out.extend_from_slice(&ts.encode());
    Ok(out)
}

/// Decode `[from:8][et_len:2][et][to:8][ts:12]` -> `(from, et, to, Hlc)`.
pub fn decode_edge_mvcc_key(bytes: &[u8]) -> Result<(u64, String, u64, Hlc)> {
    let min = ID_LEN + U16_LEN + ID_LEN + HLC_LEN;
    if bytes.len() < min {
        return Err(BedrockError::InvalidKey(format!(
            "mvcc edge key too short ({} < {min})",
            bytes.len()
        )));
    }
    let from = u64::from_be_bytes(bytes[0..ID_LEN].try_into().unwrap());
    let et_len = u16::from_be_bytes(bytes[ID_LEN..ID_LEN + U16_LEN].try_into().unwrap()) as usize;
    let et_start = ID_LEN + U16_LEN;
    let et_end = et_start + et_len;
    let expected = et_end + ID_LEN + HLC_LEN;
    if bytes.len() != expected {
        return Err(BedrockError::InvalidKey(format!(
            "mvcc edge key length {} disagrees with embedded et_len={et_len}",
            bytes.len()
        )));
    }
    let edge_type = std::str::from_utf8(&bytes[et_start..et_end])
        .map_err(|_| BedrockError::InvalidKey("edge type is not valid UTF-8".into()))?
        .to_owned();
    let to = u64::from_be_bytes(bytes[et_end..et_end + ID_LEN].try_into().unwrap());
    let hlc_bytes: [u8; HLC_LEN] = bytes[et_end + ID_LEN..].try_into().unwrap();
    Ok((from, edge_type, to, Hlc::decode(hlc_bytes)))
}

/// Encode a tagged edge value. `None` -> tombstone.
#[must_use]
pub fn encode_edge_value(edge: Option<&Edge>) -> Vec<u8> {
    match edge {
        None => vec![TAG_TOMBSTONE],
        Some(e) => {
            let mut out = Vec::with_capacity(1 + e.encoded_len());
            out.push(TAG_LIVE);
            e.encode(&mut out).unwrap();
            out
        }
    }
}

/// Decode a tagged edge value. Returns `Ok(None)` for a tombstone.
pub fn decode_edge_value(bytes: &[u8]) -> Result<Option<Edge>> {
    match bytes.first() {
        Some(&TAG_TOMBSTONE) if bytes.len() == 1 => Ok(None),
        Some(&TAG_LIVE) => Edge::decode(&bytes[1..]).map(Some).map_err(Into::into),
        Some(&tag) => Err(BedrockError::InvalidValue(format!(
            "unknown mvcc edge value tag 0x{tag:02x}"
        ))),
        None => Err(BedrockError::InvalidValue("empty mvcc edge value".into())),
    }
}

/// Write a version of edge `(from, edge_type, to)` at `ts` to **both**
/// `CF_MVCC_EDGES` and the `CF_MVCC_EDGES_IN` mirror in one atomic
/// `WriteBatch`. Rows in the two CFs are byte-identical values; only
/// the keys differ in their leading 8 bytes (`from` vs `to`).
pub fn put_versioned_edge(engine: &BedrockEngine, edge: &Edge, ts: Hlc) -> Result<()> {
    let mut batch = WriteBatch::default();
    put_versioned_edge_into_batch(&mut batch, engine, edge, ts)?;
    engine.inner_db().write(batch)?;
    Ok(())
}

/// Add the put-pair (out + in mirror) to an externally-aggregated
/// `WriteBatch`. Use this when an edge mutation lives inside a larger
/// atomic batch (e.g. live-CF + tombstone-CF + lock-CF cleanup):
/// the caller owns `batch.write()`.
pub fn put_versioned_edge_into_batch(
    batch: &mut WriteBatch,
    engine: &BedrockEngine,
    edge: &Edge,
    ts: Hlc,
) -> Result<()> {
    let out_cf = engine.cf_mvcc_edges()?;
    let in_cf = engine.cf_mvcc_edges_in()?;
    let value = encode_edge_value(Some(edge));
    batch.put_cf(
        out_cf,
        edge_mvcc_key(edge.from, &edge.edge_type, edge.to, ts)?,
        &value,
    );
    batch.put_cf(
        in_cf,
        edge_mvcc_in_key(edge.to, &edge.edge_type, edge.from, ts)?,
        &value,
    );
    Ok(())
}

/// Write a tombstone for edge `(from, edge_type, to)` at `ts` to both
/// MVCC CFs in one atomic `WriteBatch`. Mirror invariant: identical
/// tombstone byte (`[TAG_TOMBSTONE]`) under both keys.
pub fn delete_versioned_edge(
    engine: &BedrockEngine,
    from: u64,
    edge_type: &str,
    to: u64,
    ts: Hlc,
) -> Result<()> {
    let mut batch = WriteBatch::default();
    delete_versioned_edge_into_batch(&mut batch, engine, from, edge_type, to, ts)?;
    engine.inner_db().write(batch)?;
    Ok(())
}

/// Add the tombstone-pair (out + in mirror) to an externally-aggregated
/// `WriteBatch`. Symmetric to [`put_versioned_edge_into_batch`].
pub fn delete_versioned_edge_into_batch(
    batch: &mut WriteBatch,
    engine: &BedrockEngine,
    from: u64,
    edge_type: &str,
    to: u64,
    ts: Hlc,
) -> Result<()> {
    let out_cf = engine.cf_mvcc_edges()?;
    let in_cf = engine.cf_mvcc_edges_in()?;
    let value = encode_edge_value(None);
    batch.put_cf(out_cf, edge_mvcc_key(from, edge_type, to, ts)?, &value);
    batch.put_cf(in_cf, edge_mvcc_in_key(to, edge_type, from, ts)?, &value);
    Ok(())
}

// ---------------------------------------------------------------
// Edge MVCC - `to`-keyed mirror (CF_MVCC_EDGES_IN,)
// ---------------------------------------------------------------
//
// Mirror invariant: every write to CF_MVCC_EDGES for identity
// (from, et, to) at `ts` is paired with a write to
// CF_MVCC_EDGES_IN at the same `ts`, with byte-identical value, in
// the same atomic WriteBatch. The mirror exists because
// CF_MVCC_EDGES is keyed by `from`, so a `to`-prefix scan is not
// possible without it; `scan_in_edges_at` walks CF_MVCC_EDGES_IN.

/// Identity portion of an MVCC `mvcc_edges_in` key
/// (`[to:8][et_len:2][et][from:8]`). Versions of the same edge
/// share this prefix.
pub fn edge_in_identity_prefix(to: u64, edge_type: &str, from: u64) -> Result<Vec<u8>> {
    let et_len = u16_len(edge_type)?;
    let mut out = Vec::with_capacity(ID_LEN + U16_LEN + edge_type.len() + ID_LEN);
    out.extend_from_slice(&to.to_be_bytes());
    out.extend_from_slice(&et_len.to_be_bytes());
    out.extend_from_slice(edge_type.as_bytes());
    out.extend_from_slice(&from.to_be_bytes());
    Ok(out)
}

/// Encode the `mvcc_edges_in` key for `(to, edge_type, from, ts)`.
pub fn edge_mvcc_in_key(to: u64, edge_type: &str, from: u64, ts: Hlc) -> Result<Vec<u8>> {
    let mut out = edge_in_identity_prefix(to, edge_type, from)?;
    out.extend_from_slice(&ts.encode());
    Ok(out)
}

/// Decode `[to:8][et_len:2][et][from:8][ts:12]` ->
/// `(to, edge_type, from, Hlc)`. Symmetric with
/// [`decode_edge_mvcc_key`] but with `to` first.
pub fn decode_edge_mvcc_in_key(bytes: &[u8]) -> Result<(u64, String, u64, Hlc)> {
    let min = ID_LEN + U16_LEN + ID_LEN + HLC_LEN;
    if bytes.len() < min {
        return Err(BedrockError::InvalidKey(format!(
            "mvcc_edges_in key too short ({} < {min})",
            bytes.len()
        )));
    }
    let to = u64::from_be_bytes(bytes[0..ID_LEN].try_into().unwrap());
    let et_len = u16::from_be_bytes(bytes[ID_LEN..ID_LEN + U16_LEN].try_into().unwrap()) as usize;
    let et_start = ID_LEN + U16_LEN;
    let et_end = et_start + et_len;
    let expected = et_end + ID_LEN + HLC_LEN;
    if bytes.len() != expected {
        return Err(BedrockError::InvalidKey(format!(
            "mvcc_edges_in key length {} disagrees with embedded et_len={et_len}",
            bytes.len()
        )));
    }
    let edge_type = std::str::from_utf8(&bytes[et_start..et_end])
        .map_err(|_| BedrockError::InvalidKey("edge type is not valid UTF-8".into()))?
        .to_owned();
    let from = u64::from_be_bytes(bytes[et_end..et_end + ID_LEN].try_into().unwrap());
    let hlc_bytes: [u8; HLC_LEN] = bytes[et_end + ID_LEN..].try_into().unwrap();
    Ok((to, edge_type, from, Hlc::decode(hlc_bytes)))
}

/// all outgoing edges of `from` visible at MVCC snapshot
/// `tx_ts`. Forward-iterates `CF_MVCC_EDGES` under the 8-byte
/// `from` prefix, groups versions by `(et, to)` identity, picks
/// the latest version with `version_ts <= tx_ts` per identity.
/// Tombstones are honoured: an identity whose latest visible
/// version is `TAG_TOMBSTONE` is omitted from the result.
///
/// `CF_MVCC_EDGES` keys are
/// `[from:8][et_len:2][et][to:8][version_ts:12]`, so versions of
/// the same `(et, to)` are contiguous and ordered by ascending
/// `version_ts`. We exploit this layout for a single forward pass.
///
/// Cost: `O(versions(from))`. Production paths expect per-vertex
/// degrees in the hundreds; that keeps the scan comparable to a
/// live `scan_out_edges` plus per-edge `get_edge_at`.
pub fn scan_out_edges_at(engine: &BedrockEngine, from: u64, tx_ts: Hlc) -> Result<Vec<Edge>> {
    let cf = engine.cf_mvcc_edges()?;
    let prefix: [u8; ID_LEN] = from.to_be_bytes();
    scan_versioned_edges(engine, cf, prefix, tx_ts, |k| {
        let (k_from, et, to, ts) = decode_edge_mvcc_key(k)?;
        Ok((k_from, et, to, ts))
    })
}

/// all incoming edges of `to` visible at MVCC snapshot
/// `tx_ts`. Symmetric to [`scan_out_edges_at`] but iterates the
/// `to`-keyed mirror `CF_MVCC_EDGES_IN`. Decoded result is a
/// `Vec<Edge>` with `Edge.from`/`Edge.to` set to the original
/// directional sense (the mirror only flips the *key*, never the
/// stored `Edge` payload).
pub fn scan_in_edges_at(engine: &BedrockEngine, to: u64, tx_ts: Hlc) -> Result<Vec<Edge>> {
    let cf = engine.cf_mvcc_edges_in()?;
    let prefix: [u8; ID_LEN] = to.to_be_bytes();
    scan_versioned_edges(engine, cf, prefix, tx_ts, |k| {
        // Mirror key layout: `[to:8][et_len:2][et][from:8][ts:12]`.
        // Map back to the canonical (anchor, et, peer, ts) tuple
        // expected by the group-by pass: anchor=to, peer=from.
        let (k_to, et, k_from, ts) = decode_edge_mvcc_in_key(k)?;
        Ok((k_to, et, k_from, ts))
    })
}

/// Shared forward-scan + group-by-identity for snapshot edge reads.
/// `prefix` is the 8-byte anchor (`from` for the out CF, `to` for
/// the in mirror). `key_decode` extracts `(anchor, et, peer, ts)`
/// in a CF-agnostic shape so the loop logic is identical.
fn flush_scanned_identity(latest: &mut Option<Vec<u8>>, out: &mut Vec<Edge>) -> Result<()> {
    if let Some(val) = latest.take() {
        if let Some(edge) = decode_edge_value(&val)? {
            out.push(edge);
        }
    }
    Ok(())
}

fn scan_versioned_edges<F>(
    engine: &BedrockEngine,
    cf: &ColumnFamily,
    prefix: [u8; ID_LEN],
    tx_ts: Hlc,
    key_decode: F,
) -> Result<Vec<Edge>>
where
    F: Fn(&[u8]) -> Result<(u64, String, u64, Hlc)>,
{
    let anchor = u64::from_be_bytes(prefix);
    let mut current_id: Option<(String, u64)> = None;
    let mut current_latest: Option<Vec<u8>> = None;
    let mut result: Vec<Edge> = Vec::new();

    let mode = IteratorMode::From(&prefix, rocksdb::Direction::Forward);
    for item in engine.inner_db().iterator_cf(cf, mode) {
        let (key, val) = item?;
        if !key.starts_with(&prefix) {
            break;
        }
        let (k_anchor, et, peer, version_ts) = key_decode(&key)?;
        if k_anchor != anchor {
            break;
        }
        let id = (et, peer);

        if current_id.as_ref() != Some(&id) {
            flush_scanned_identity(&mut current_latest, &mut result)?;
            current_id = Some(id);
        }
        if version_ts <= tx_ts {
            current_latest = Some(val.into_vec());
        }
        // Versions newer than `tx_ts` in the same identity are
        // skipped - they cannot shadow the latest <= tx_ts because
        // CF order is ascending within a `(anchor, et, peer)` group.
    }
    flush_scanned_identity(&mut current_latest, &mut result)?;
    Ok(result)
}

/// Snapshot read: edge `(from, et, to)` visible at `tx_ts`.
pub fn get_edge_at(
    engine: &BedrockEngine,
    from: u64,
    edge_type: &str,
    to: u64,
    tx_ts: Hlc,
) -> Result<Option<Edge>> {
    let cf = engine.cf_mvcc_edges()?;
    let prefix = edge_identity_prefix(from, edge_type, to)?;
    let key = edge_mvcc_key(from, edge_type, to, tx_ts)?;
    seek_for_prev_within_prefix(engine, cf, &prefix, &key)?
        .map(|bytes| decode_edge_value(&bytes))
        .transpose()
        .map(Option::flatten)
}

// ---------------------------------------------------------------
// Mirror backfill
// ---------------------------------------------------------------

/// Marker key in `CF_ENGINE_META` recording that the one-shot
/// `CF_MVCC_EDGES_IN` backfill has run on this engine instance.
/// `CF_ENGINE_META` is the dedicated namespace for engine-local
/// bookkeeping; it is **not** raft-replicated, so a direct write
/// here cannot diverge metastore replicas.
const MIRROR_BACKFILL_MARKER: &[u8] = b"__bedrock/mvcc_edges_in/backfill_v1__";

/// Idempotent backfill of `CF_MVCC_EDGES_IN` from `CF_MVCC_EDGES`.
///
/// **When this runs:** at engine open. Guarded by a marker row in
/// `CF_ENGINE_META`: if the marker is present, this is a no-op.
/// The marker is written **after** the backfill completes
/// successfully, so a crash mid-backfill leaves the marker absent
/// and the next `open` retries the whole sweep - safe because
/// mirror writes are idempotent (same key + same value
/// byte-for-byte).
///
/// Returns the number of rows backfilled. `0` is the steady-state
/// answer for instances that have already migrated.
pub fn backfill_mvcc_edges_in_mirror(engine: &BedrockEngine) -> Result<usize> {
    const FLUSH_EVERY: usize = 1024;

    let meta_cf = engine.cf_engine_meta()?;
    if engine
        .inner_db()
        .get_cf(meta_cf, MIRROR_BACKFILL_MARKER)?
        .is_some()
    {
        return Ok(0);
    }

    let out_cf = engine.cf_mvcc_edges()?;
    let in_cf = engine.cf_mvcc_edges_in()?;
    let mut batch = WriteBatch::default();
    let mut count = 0usize;

    // Cross-prefix scan: must use `full_iterator_cf` to escape the
    // CF_MVCC_EDGES prefix extractor. Without it, the
    // backfill stops at the first 8-byte anchor boundary and silently
    // skips every other vertex's edges - which would leave the mirror
    // half-populated and break invariant.
    for item in engine.full_iterator_cf(out_cf) {
        let (raw_k, raw_v) = item?;
        let (from, et, to, ts) = decode_edge_mvcc_key(&raw_k)?;
        let mirror_key = edge_mvcc_in_key(to, &et, from, ts)?;
        batch.put_cf(in_cf, mirror_key, raw_v);
        count += 1;
        if count % FLUSH_EVERY == 0 {
            engine.inner_db().write(std::mem::take(&mut batch))?;
        }
    }
    // Final batch: write whatever remains plus the marker, atomically.
    batch.put_cf(meta_cf, MIRROR_BACKFILL_MARKER, b"");
    engine.inner_db().write(batch)?;
    Ok(count)
}

// ---------------------------------------------------------------
// Retention
// ---------------------------------------------------------------

/// Retention policy for the MVCC column families.
///
/// Semantics of [`BedrockEngine::prune_mvcc_before`]: for every entity
/// (vertex id, or edge identity) keep the **newest** version at or
/// before `watermark` plus everything strictly newer than it. Versions
/// older than that are dropped, except when doing so would leave fewer
/// than `min_versions_to_keep` rows for the entity - in which case the
/// N most-recent rows are kept regardless of watermark.
///
/// This gives callers two knobs they can reason about independently:
///
/// * `watermark` - the time-travel floor. Reads `tx_ts >= watermark`
///   continue to resolve after the prune; reads older than that may
///   or may not resolve, depending on how much pre-watermark history
///   the entity had.
/// * `min_versions_to_keep` - a simple disaster-recovery knob so a
///   low-churn entity (e.g. one write ever, five years ago) doesn't
///   lose its only row to an over-eager watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MvccRetention {
    /// Time-travel floor - versions strictly older than the newest row
    /// `<= watermark` are candidates for pruning.
    pub watermark: Hlc,
    /// Minimum number of most-recent versions to keep per entity,
    /// regardless of watermark.
    pub min_versions_to_keep: usize,
}

impl MvccRetention {
    /// Keep every version (no-op prune). Useful for tests that want to
    /// assert the MVCC path is stable without retention interference.
    #[must_use]
    pub const fn keep_all() -> Self {
        Self {
            watermark: Hlc::ZERO,
            min_versions_to_keep: usize::MAX,
        }
    }
}

/// Outcome of a prune sweep - how many rows were deleted per CF.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PruneReport {
    pub vertices_deleted: usize,
    pub edges_deleted: usize,
}

/// Ordered `(Hlc, raw key)` pairs for one entity, newest last. Used
/// by the retention pass to pick which rows to drop.
type VersionList = Vec<(Hlc, Box<[u8]>)>;

impl BedrockEngine {
    /// Point-read the version of `id` visible at `tx_ts`. `Ok(None)` if
    /// no version is at or before `tx_ts`, or if the newest visible
    /// row is a tombstone.
    pub fn get_vertex_as_of(&self, id: u64, tx_ts: Hlc) -> Result<Option<Vertex>> {
        get_vertex_at(self, id, tx_ts)
    }

    /// Point-read edge `(from, et, to)` at `tx_ts`. Semantics mirror
    /// [`BedrockEngine::get_vertex_as_of`].
    pub fn get_edge_as_of(
        &self,
        from: u64,
        edge_type: &str,
        to: u64,
        tx_ts: Hlc,
    ) -> Result<Option<Edge>> {
        get_edge_at(self, from, edge_type, to, tx_ts)
    }

    /// Drop pre-watermark MVCC history according to `retention`.
    ///
    /// Runs one full scan per MVCC CF; deletions are batched. Safe to
    /// call concurrently with reads - each delete is a normal `WriteBatch`
    /// and a reader mid-iteration will simply miss the pruned row
    /// (which is the intended semantics).
    pub fn prune_mvcc_before(&self, retention: MvccRetention) -> Result<PruneReport> {
        Ok(PruneReport {
            vertices_deleted: prune_vertices(self, retention)?,
            edges_deleted: prune_edges(self, retention)?,
        })
    }
}

fn prune_vertices(engine: &BedrockEngine, retention: MvccRetention) -> Result<usize> {
    let cf = engine.cf_mvcc_vertices()?;
    // Group keys by vertex id; within each group RocksDB already
    // orders them by HLC because the key layout is `[id][ts]`.
    let mut by_id: BTreeMap<u64, VersionList> = BTreeMap::new();
    for item in engine.inner_db().iterator_cf(cf, IteratorMode::Start) {
        let (raw_k, _) = item?;
        let (id, hlc) = decode_vertex_mvcc_key(&raw_k)?;
        by_id.entry(id).or_default().push((hlc, raw_k));
    }
    let mut batch = WriteBatch::default();
    let mut deleted = 0;
    for versions in by_id.into_values() {
        for k in select_prunable(&versions, retention) {
            batch.delete_cf(cf, k);
            deleted += 1;
        }
    }
    if deleted > 0 {
        engine.inner_db().write(batch)?;
    }
    Ok(deleted)
}

/// Prune MVCC edge versions across `CF_MVCC_EDGES` and its
/// `CF_MVCC_EDGES_IN` mirror in lockstep. The CF order on
/// `CF_MVCC_EDGES` keys (`[from][et_len][et][to][ts]`) groups
/// versions of the same identity contiguously; we walk the out CF,
/// pick prunable rows via [`select_prunable`], and for each pruned
/// version emit `delete_cf` to **both** CFs in one atomic
/// `WriteBatch`. The mirror invariant holds in reverse:
/// every out row has a paired in row at the same identity-and-ts,
/// so deleting both is sufficient to keep the mirror consistent.
///
/// Returns the number of logical edge versions pruned (one
/// version = two physical deletes, counted once).
fn prune_edges(engine: &BedrockEngine, retention: MvccRetention) -> Result<usize> {
    let out_cf = engine.cf_mvcc_edges()?;
    let in_cf = engine.cf_mvcc_edges_in()?;

    // Group by `(from, edge_type, to)`. We key the map by the encoded
    // identity bytes so we don't pay for a String allocation per row.
    // Each value also carries the decoded identity so we can build the
    // mirror key without re-parsing on the delete pass.
    let mut by_identity: BTreeMap<Vec<u8>, EdgeVersionList> = BTreeMap::new();
    // Cross-prefix sweep: same prefix-extractor escape as the
    // backfill loop above. Plain `iterator_cf(.., Start)`
    // would walk only the first `from` and stop, so retention would
    // silently leak old versions for every other vertex.
    for item in engine.full_iterator_cf(out_cf) {
        let (raw_k, _) = item?;
        let (from, et, to, hlc) = decode_edge_mvcc_key(&raw_k)?;
        let identity = edge_identity_prefix(from, &et, to)?;
        by_identity.entry(identity).or_default().push(EdgeVersion {
            hlc,
            out_key: raw_k,
            from,
            edge_type: et,
            to,
        });
    }
    let mut batch = WriteBatch::default();
    let mut deleted = 0;
    for versions in by_identity.into_values() {
        // `select_prunable` works on (Hlc, raw-key) tuples - adapt.
        let bare: VersionList = versions
            .iter()
            .map(|v| (v.hlc, v.out_key.clone()))
            .collect();
        let prunable_count = select_prunable(&bare, retention).count();
        for v in &versions[..prunable_count] {
            batch.delete_cf(out_cf, &v.out_key);
            batch.delete_cf(in_cf, edge_mvcc_in_key(v.to, &v.edge_type, v.from, v.hlc)?);
            deleted += 1;
        }
    }
    if deleted > 0 {
        engine.inner_db().write(batch)?;
    }
    Ok(deleted)
}

/// Per-version metadata accumulated during the prune scan: enough to
/// rebuild both the out-CF key and its mirror in-CF key on the
/// delete pass without re-decoding from raw bytes.
struct EdgeVersion {
    hlc: Hlc,
    out_key: Box<[u8]>,
    from: u64,
    edge_type: String,
    to: u64,
}
type EdgeVersionList = Vec<EdgeVersion>;

/// Given an entity's versions in ascending-HLC order, return the keys
/// that should be deleted under `retention`. Pure function so it can
/// be unit-tested in isolation.
fn select_prunable(
    versions: &[(Hlc, Box<[u8]>)],
    retention: MvccRetention,
) -> impl Iterator<Item = &[u8]> + '_ {
    // Index of the newest version with ts <= watermark, if any; 0 means
    // everything is strictly after the watermark - nothing prunable.
    let keep_from = versions
        .iter()
        .rposition(|(ts, _)| *ts <= retention.watermark)
        .unwrap_or_default();
    // Apply min_versions_to_keep floor: never prune below it.
    let min_keep = retention.min_versions_to_keep.min(versions.len());
    let cap_for_min = versions.len().saturating_sub(min_keep);
    let cut = keep_from.min(cap_for_min);
    versions[..cut].iter().map(|(_, k)| k.as_ref())
}

// ---------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------

fn seek_for_prev_within_prefix(
    engine: &BedrockEngine,
    cf: &ColumnFamily,
    prefix: &[u8],
    key: &[u8],
) -> Result<Option<Vec<u8>>> {
    let mut iter = engine.inner_db().raw_iterator_cf(cf);
    iter.seek_for_prev(key);
    if !iter.valid() {
        iter.status()?;
        return Ok(None);
    }
    let k = iter
        .key()
        .ok_or_else(|| BedrockError::InvalidValue("iterator valid but key() is None".into()))?;
    if !k.starts_with(prefix) {
        // The previous key belongs to a different entity - we're before
        // the first version of the requested one.
        return Ok(None);
    }
    let v = iter
        .value()
        .ok_or_else(|| BedrockError::InvalidValue("iterator valid but value() is None".into()))?;
    Ok(Some(v.to_vec()))
}

fn u16_len(s: &str) -> Result<u16> {
    u16::try_from(s.len()).map_err(|_| {
        BedrockError::InvalidKey(format!("edge type too long ({} bytes, max 65535)", s.len()))
    })
}

// Re-export the constants at the module level so the docs show them
// in the same namespace as the encoders.
pub use crate::cf::{
    CF_MVCC_EDGES as CF_MVCC_EDGES_NAME, CF_MVCC_VERTICES as CF_MVCC_VERTICES_NAME,
};

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_proto::v1::{Edge, Vertex};

    fn vertex(id: u64, t: &str) -> Vertex {
        Vertex {
            id,
            vertex_type: t.into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn edge(from: u64, to: u64, et: &str, w: f64) -> Edge {
        Edge {
            from,
            to,
            edge_type: et.into(),
            weight: w,
            properties: vec![],
            updated_at: None,
        }
    }

    fn open() -> (tempfile::TempDir, BedrockEngine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = BedrockEngine::open(dir.path()).unwrap();
        (dir, engine)
    }

    // --- vertex key/value round-trips (parity with legacy tests) ---

    #[test]
    fn vertex_key_is_sortable_by_id_then_ts() {
        let a = vertex_mvcc_key(1, Hlc::new(10, 0));
        let b = vertex_mvcc_key(1, Hlc::new(10, 1));
        let c = vertex_mvcc_key(1, Hlc::new(11, 0));
        let d = vertex_mvcc_key(2, Hlc::new(0, 0));
        assert!(a < b);
        assert!(b < c);
        assert!(c < d);
    }

    #[test]
    fn vertex_key_roundtrip() {
        let ts = Hlc::new(42, 7);
        let k = vertex_mvcc_key(123, ts);
        let (id, back) = decode_vertex_mvcc_key(&k).unwrap();
        assert_eq!(id, 123);
        assert_eq!(back, ts);
    }

    #[test]
    fn vertex_value_roundtrip_live_and_tombstone() {
        let v = vertex(7, "Person");
        let live = encode_vertex_value(Some(&v));
        assert_eq!(live[0], TAG_LIVE);
        assert_eq!(decode_vertex_value(&live).unwrap(), Some(v));

        let tomb = encode_vertex_value(None);
        assert_eq!(tomb, vec![TAG_TOMBSTONE]);
        assert!(decode_vertex_value(&tomb).unwrap().is_none());
    }

    #[test]
    fn vertex_decode_rejects_unknown_tag() {
        assert!(decode_vertex_value(&[0xff]).is_err());
        assert!(decode_vertex_value(&[]).is_err());
        assert!(decode_vertex_mvcc_key(&[0u8; 19]).is_err());
    }

    #[test]
    fn vertex_snapshot_returns_latest_visible_version() {
        let (_d, engine) = open();
        let v1 = vertex(1, "V1");
        let v2 = vertex(1, "V2");
        let v3 = vertex(1, "V3");
        put_versioned_vertex(&engine, 1, Hlc::new(10, 0), Some(&v1)).unwrap();
        put_versioned_vertex(&engine, 1, Hlc::new(20, 0), Some(&v2)).unwrap();
        put_versioned_vertex(&engine, 1, Hlc::new(30, 0), Some(&v3)).unwrap();

        assert!(engine
            .get_vertex_as_of(1, Hlc::new(5, 0))
            .unwrap()
            .is_none());
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(15, 0))
                .unwrap()
                .unwrap(),
            v1
        );
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(25, 0))
                .unwrap()
                .unwrap(),
            v2
        );
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(u64::MAX, 0))
                .unwrap()
                .unwrap(),
            v3
        );
    }

    #[test]
    fn vertex_tombstone_hides_snapshot_read() {
        let (_d, engine) = open();
        let v = vertex(5, "Alive");
        put_versioned_vertex(&engine, 5, Hlc::new(10, 0), Some(&v)).unwrap();
        put_versioned_vertex(&engine, 5, Hlc::new(20, 0), None).unwrap();

        assert_eq!(
            engine
                .get_vertex_as_of(5, Hlc::new(15, 0))
                .unwrap()
                .unwrap(),
            v
        );
        assert!(engine
            .get_vertex_as_of(5, Hlc::new(25, 0))
            .unwrap()
            .is_none());
    }

    #[test]
    fn vertex_snapshot_does_not_leak_across_ids() {
        let (_d, engine) = open();
        let v2 = vertex(2, "other");
        put_versioned_vertex(&engine, 2, Hlc::new(10, 0), Some(&v2)).unwrap();
        assert!(engine
            .get_vertex_as_of(1, Hlc::new(u64::MAX, 0))
            .unwrap()
            .is_none());
    }

    // --- edge key/value/snapshot ---

    #[test]
    fn edge_key_roundtrip_and_sort() {
        let a = edge_mvcc_key(1, "FRIEND", 2, Hlc::new(10, 0)).unwrap();
        let b = edge_mvcc_key(1, "FRIEND", 2, Hlc::new(11, 0)).unwrap();
        let c = edge_mvcc_key(1, "FRIEND", 3, Hlc::new(0, 0)).unwrap();
        assert!(a < b, "same edge, bump ts -> sorts later");
        assert!(b < c, "next `to` -> sorts later regardless of ts");
        let (from, et, to, ts) = decode_edge_mvcc_key(&a).unwrap();
        assert_eq!((from, et.as_str(), to), (1, "FRIEND", 2));
        assert_eq!(ts, Hlc::new(10, 0));
    }

    #[test]
    fn edge_decode_rejects_malformed_keys() {
        assert!(decode_edge_mvcc_key(&[0u8; 10]).is_err());
        let mut short = Vec::new();
        short.extend_from_slice(&1u64.to_be_bytes());
        short.extend_from_slice(&99u16.to_be_bytes());
        short.extend_from_slice(b"short");
        short.extend_from_slice(&2u64.to_be_bytes());
        short.extend_from_slice(&[0u8; HLC_LEN]);
        assert!(decode_edge_mvcc_key(&short).is_err());
    }

    #[test]
    fn edge_value_roundtrip_live_and_tombstone() {
        let e = edge(1, 2, "FRIEND", 0.5);
        let live = encode_edge_value(Some(&e));
        assert_eq!(live[0], TAG_LIVE);
        assert_eq!(decode_edge_value(&live).unwrap(), Some(e));

        let tomb = encode_edge_value(None);
        assert_eq!(tomb, vec![TAG_TOMBSTONE]);
        assert!(decode_edge_value(&tomb).unwrap().is_none());
    }

    #[test]
    fn edge_snapshot_returns_latest_visible_version() {
        let (_d, engine) = open();
        let e_old = edge(1, 2, "FRIEND", 0.1);
        let e_mid = edge(1, 2, "FRIEND", 0.5);
        let e_new = edge(1, 2, "FRIEND", 0.9);
        put_versioned_edge(&engine, &e_old, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &e_mid, Hlc::new(20, 0)).unwrap();
        put_versioned_edge(&engine, &e_new, Hlc::new(30, 0)).unwrap();

        assert!(engine
            .get_edge_as_of(1, "FRIEND", 2, Hlc::new(5, 0))
            .unwrap()
            .is_none());
        assert_eq!(
            engine
                .get_edge_as_of(1, "FRIEND", 2, Hlc::new(15, 0))
                .unwrap()
                .unwrap(),
            e_old
        );
        assert_eq!(
            engine
                .get_edge_as_of(1, "FRIEND", 2, Hlc::new(25, 0))
                .unwrap()
                .unwrap(),
            e_mid
        );
        assert_eq!(
            engine
                .get_edge_as_of(1, "FRIEND", 2, Hlc::new(u64::MAX, 0))
                .unwrap()
                .unwrap(),
            e_new
        );
    }

    #[test]
    fn edge_tombstone_hides_snapshot_read() {
        let (_d, engine) = open();
        let e = edge(1, 2, "FRIEND", 0.5);
        put_versioned_edge(&engine, &e, Hlc::new(10, 0)).unwrap();
        delete_versioned_edge(&engine, 1, "FRIEND", 2, Hlc::new(20, 0)).unwrap();

        assert_eq!(
            engine
                .get_edge_as_of(1, "FRIEND", 2, Hlc::new(15, 0))
                .unwrap()
                .unwrap(),
            e
        );
        assert!(engine
            .get_edge_as_of(1, "FRIEND", 2, Hlc::new(25, 0))
            .unwrap()
            .is_none());
    }

    #[test]
    fn edge_snapshot_does_not_leak_across_edge_types() {
        let (_d, engine) = open();
        let e_friend = edge(1, 2, "FRIEND", 0.5);
        put_versioned_edge(&engine, &e_friend, Hlc::new(10, 0)).unwrap();
        assert!(engine
            .get_edge_as_of(1, "FOLLOWS", 2, Hlc::new(100, 0))
            .unwrap()
            .is_none());
    }

    // --- mvcc_edges_in mirror codec ---

    #[test]
    fn edge_in_key_roundtrip_and_sort() {
        let a = edge_mvcc_in_key(2, "FRIEND", 1, Hlc::new(10, 0)).unwrap();
        let b = edge_mvcc_in_key(2, "FRIEND", 1, Hlc::new(11, 0)).unwrap();
        let c = edge_mvcc_in_key(2, "FRIEND", 9, Hlc::new(0, 0)).unwrap();
        let d = edge_mvcc_in_key(3, "FRIEND", 1, Hlc::new(0, 0)).unwrap();
        assert!(a < b, "same edge, bump ts -> sorts later");
        assert!(b < c, "next `from` -> sorts later regardless of ts");
        assert!(c < d, "next `to` -> sorts later regardless of `from`");
        let (to, et, from, ts) = decode_edge_mvcc_in_key(&a).unwrap();
        assert_eq!((to, et.as_str(), from), (2, "FRIEND", 1));
        assert_eq!(ts, Hlc::new(10, 0));
    }

    #[test]
    fn edge_in_key_groups_by_to_then_et_then_from() {
        // Iteration order under a `to` prefix scan: same (et, from)
        // versions are contiguous, ordered by ascending ts. Different
        // (et, from) groups are ordered lexicographically by the
        // identity prefix.
        let a = edge_mvcc_in_key(7, "FRIEND", 1, Hlc::new(10, 0)).unwrap();
        let b = edge_mvcc_in_key(7, "FRIEND", 1, Hlc::new(11, 0)).unwrap();
        let c = edge_mvcc_in_key(7, "FRIEND", 2, Hlc::new(0, 0)).unwrap();
        let d = edge_mvcc_in_key(7, "FOLLOWS", 99, Hlc::new(0, 0)).unwrap();

        // Same prefix-len identity (`FRIEND` < `FOLLOWS`?). Lexicographic
        // ordering on the et bytes governs cross-group sort. Verify only
        // that within a single (et, from) group, ts increases.
        assert!(a < b);
        assert!(b < c);
        // Ensure ordering between groups is governed by the identity
        // prefix, not by ts (d has ts=0 but a different (et, from)).
        let (to_a, et_a, from_a, _) = decode_edge_mvcc_in_key(&a).unwrap();
        let (to_d, et_d, from_d, _) = decode_edge_mvcc_in_key(&d).unwrap();
        assert_eq!(to_a, 7);
        assert_eq!(to_d, 7);
        assert_ne!((et_a, from_a), (et_d, from_d));
    }

    #[test]
    fn edge_in_decode_rejects_malformed_keys() {
        assert!(decode_edge_mvcc_in_key(&[0u8; 10]).is_err());
        let mut short = Vec::new();
        short.extend_from_slice(&1u64.to_be_bytes());
        short.extend_from_slice(&99u16.to_be_bytes());
        short.extend_from_slice(b"short");
        short.extend_from_slice(&2u64.to_be_bytes());
        short.extend_from_slice(&[0u8; HLC_LEN]);
        assert!(decode_edge_mvcc_in_key(&short).is_err());
    }

    #[test]
    fn edge_in_key_diverges_from_out_key_on_layout() {
        // Same identity tuple under both codecs -> different bytes,
        // because the first 8 bytes are `from` for `mvcc_edges` and
        // `to` for `mvcc_edges_in`.
        let out = edge_mvcc_key(1, "FRIEND", 2, Hlc::new(10, 0)).unwrap();
        let in_ = edge_mvcc_in_key(2, "FRIEND", 1, Hlc::new(10, 0)).unwrap();
        assert_ne!(out, in_);
        // But values they point to in their respective CFs are
        // byte-identical (mirror invariant - verified at the write
        // path in).
    }

    #[test]
    fn engine_exposes_mvcc_edges_in_cf() {
        let (_d, engine) = open();
        // Just assert the CF was created and is accessible. Write/read
        // through it lands in.2; here we only verify the handle.
        engine.cf_mvcc_edges_in().unwrap();
    }

    // --- mirror invariant under put / delete ---

    fn read_raw_mvcc_edge(engine: &BedrockEngine, key: &[u8]) -> Option<Vec<u8>> {
        engine
            .inner_db()
            .get_cf(engine.cf_mvcc_edges().unwrap(), key)
            .unwrap()
    }
    fn read_raw_mvcc_edge_in(engine: &BedrockEngine, key: &[u8]) -> Option<Vec<u8>> {
        engine
            .inner_db()
            .get_cf(engine.cf_mvcc_edges_in().unwrap(), key)
            .unwrap()
    }

    #[test]
    fn put_versioned_edge_writes_both_cfs_with_identical_value() {
        let (_d, engine) = open();
        let e = edge(1, 2, "FRIEND", 0.5);
        let ts = Hlc::new(10, 0);
        put_versioned_edge(&engine, &e, ts).unwrap();

        let out_key = edge_mvcc_key(1, "FRIEND", 2, ts).unwrap();
        let in_key = edge_mvcc_in_key(2, "FRIEND", 1, ts).unwrap();
        let out_val = read_raw_mvcc_edge(&engine, &out_key).expect("out row");
        let in_val = read_raw_mvcc_edge_in(&engine, &in_key).expect("in row");
        assert_eq!(out_val, in_val, "mirror values must be byte-identical");

        // Decoded payload roundtrips on both sides.
        assert_eq!(decode_edge_value(&out_val).unwrap(), Some(e.clone()));
        assert_eq!(decode_edge_value(&in_val).unwrap(), Some(e));
    }

    #[test]
    fn delete_versioned_edge_writes_tombstone_on_both_cfs() {
        let (_d, engine) = open();
        let ts = Hlc::new(10, 0);
        delete_versioned_edge(&engine, 7, "FOLLOWS", 9, ts).unwrap();

        let out_key = edge_mvcc_key(7, "FOLLOWS", 9, ts).unwrap();
        let in_key = edge_mvcc_in_key(9, "FOLLOWS", 7, ts).unwrap();
        let out_val = read_raw_mvcc_edge(&engine, &out_key).expect("out tombstone");
        let in_val = read_raw_mvcc_edge_in(&engine, &in_key).expect("in tombstone");
        assert_eq!(out_val, vec![TAG_TOMBSTONE]);
        assert_eq!(in_val, vec![TAG_TOMBSTONE]);
    }

    #[test]
    fn upsert_edge_keeps_mirror_in_sync() {
        // High-level API: every mvcc-touching write path must emit a
        // mirror row. upsert_edge -> put_versioned_edge_into_batch.
        let (_d, engine) = open();
        let e = edge(11, 22, "MIRRORED", 0.1);
        let ts = Hlc::new(100, 5);
        engine.upsert_edge(&e, ts).unwrap();

        let out_val = read_raw_mvcc_edge(&engine, &edge_mvcc_key(11, "MIRRORED", 22, ts).unwrap())
            .expect("out");
        let in_val =
            read_raw_mvcc_edge_in(&engine, &edge_mvcc_in_key(22, "MIRRORED", 11, ts).unwrap())
                .expect("in");
        assert_eq!(out_val, in_val);
    }

    #[test]
    fn soft_delete_edge_keeps_mirror_in_sync() {
        let (_d, engine) = open();
        let e = edge(11, 22, "FRIEND", 0.1);
        engine.upsert_edge(&e, Hlc::new(10, 0)).unwrap();
        let del_ts = Hlc::new(20, 0);
        engine
            .soft_delete_edge(11, "FRIEND", 22, del_ts, std::time::Duration::from_secs(60))
            .unwrap();

        // Both MVCC CFs carry the tombstone row at del_ts.
        let out_val =
            read_raw_mvcc_edge(&engine, &edge_mvcc_key(11, "FRIEND", 22, del_ts).unwrap())
                .expect("out tombstone");
        let in_val = read_raw_mvcc_edge_in(
            &engine,
            &edge_mvcc_in_key(22, "FRIEND", 11, del_ts).unwrap(),
        )
        .expect("in tombstone");
        assert_eq!(out_val, in_val);
        assert_eq!(out_val, vec![TAG_TOMBSTONE]);
    }

    #[test]
    fn restore_edge_keeps_mirror_in_sync() {
        let (_d, engine) = open();
        let e = edge(11, 22, "FRIEND", 0.1);
        engine.upsert_edge(&e, Hlc::new(10, 0)).unwrap();
        engine
            .soft_delete_edge(
                11,
                "FRIEND",
                22,
                Hlc::new(20, 0),
                std::time::Duration::from_secs(60),
            )
            .unwrap();
        let restore_at = Hlc::new(25, 0);
        engine
            .restore_edge(11, "FRIEND", 22, Hlc::new(25, 0), restore_at)
            .unwrap()
            .expect("restored");

        let out_val = read_raw_mvcc_edge(
            &engine,
            &edge_mvcc_key(11, "FRIEND", 22, restore_at).unwrap(),
        )
        .expect("out restored row");
        let in_val = read_raw_mvcc_edge_in(
            &engine,
            &edge_mvcc_in_key(22, "FRIEND", 11, restore_at).unwrap(),
        )
        .expect("in restored row");
        assert_eq!(out_val, in_val);
    }

    /// full lifecycle through the snapshot read path.
    ///
    /// Walks an edge through `live -> soft-delete -> restore` and
    /// asserts what each phase looks like to `scan_out_edges_at`
    /// AND `scan_in_edges_at` at every relevant timestamp. The
    /// mirror-only tests above prove the write side; this one
    /// proves the *read* side returns identical sets through both
    /// CFs at every snapshot, which is the tx-bound traversal
    /// contract that and ride on.
    #[test]
    fn soft_delete_then_restore_round_trip_through_scan() {
        let (_d, engine) = open();
        let from = 11u64;
        let to = 22u64;
        let et = "FRIEND";
        let live_ts = Hlc::new(10, 0);
        let del_ts = Hlc::new(20, 0);
        let restore_ts = Hlc::new(30, 0);

        // Phase 1: write the live edge at live_ts.
        engine
            .upsert_edge(&edge(from, to, et, 0.5), live_ts)
            .unwrap();

        // Phase 2: soft-delete at del_ts.
        engine
            .soft_delete_edge(from, et, to, del_ts, std::time::Duration::from_secs(60))
            .unwrap();

        // Phase 3: restore at restore_ts (different weight to
        // distinguish the row from the original).
        engine
            .restore_edge(from, et, to, Hlc::new(25, 0), restore_ts)
            .unwrap()
            .expect("restored");

        let out_at = |ts: Hlc| {
            scan_out_edges_at(&engine, from, ts)
                .unwrap()
                .into_iter()
                .map(|e| (e.from, e.edge_type, e.to))
                .collect::<Vec<_>>()
        };
        let in_at = |ts: Hlc| {
            scan_in_edges_at(&engine, to, ts)
                .unwrap()
                .into_iter()
                .map(|e| (e.from, e.edge_type, e.to))
                .collect::<Vec<_>>()
        };

        // Snapshot before any write - both views empty.
        let before_live = Hlc::new(5, 0);
        assert_eq!(out_at(before_live), Vec::<(u64, String, u64)>::new());
        assert_eq!(in_at(before_live), Vec::<(u64, String, u64)>::new());

        // At live_ts: edge visible through both directions.
        let expected_live = vec![(from, et.to_string(), to)];
        assert_eq!(out_at(live_ts), expected_live);
        assert_eq!(in_at(live_ts), expected_live);

        // Between live and delete: still visible.
        let between = Hlc::new(15, 0);
        assert_eq!(out_at(between), expected_live);
        assert_eq!(in_at(between), expected_live);

        // At del_ts: tombstone, edge hidden from snapshot.
        assert_eq!(out_at(del_ts), Vec::<(u64, String, u64)>::new());
        assert_eq!(in_at(del_ts), Vec::<(u64, String, u64)>::new());

        // Between delete and restore: still tombstoned.
        let after_del = Hlc::new(25, 0);
        assert_eq!(out_at(after_del), Vec::<(u64, String, u64)>::new());
        assert_eq!(in_at(after_del), Vec::<(u64, String, u64)>::new());

        // At restore_ts and beyond: edge visible again, identical
        // through both CFs.
        let after_restore = Hlc::new(40, 0);
        assert_eq!(out_at(restore_ts), expected_live);
        assert_eq!(in_at(restore_ts), expected_live);
        assert_eq!(out_at(after_restore), expected_live);
        assert_eq!(in_at(after_restore), expected_live);

        // Cross-check: out and in views never disagree at any
        // timestamp we just probed (mirror invariant on the read
        // side).
        for ts in [
            before_live,
            live_ts,
            between,
            del_ts,
            after_del,
            restore_ts,
            after_restore,
        ] {
            assert_eq!(
                out_at(ts),
                in_at(ts),
                "mirror divergence at ts={ts:?}: out and in views must agree"
            );
        }
    }

    #[test]
    fn batch_put_edge_versioned_keeps_mirror_in_sync() {
        let (_d, engine) = open();
        let e = edge(33, 44, "BATCHED", 0.7);
        let ts = Hlc::new(50, 1);
        let mut batch = engine.batch();
        batch.put_edge_versioned(&e, ts).unwrap();
        engine.apply(batch).unwrap();

        let out = read_raw_mvcc_edge(&engine, &edge_mvcc_key(33, "BATCHED", 44, ts).unwrap());
        let in_ = read_raw_mvcc_edge_in(&engine, &edge_mvcc_in_key(44, "BATCHED", 33, ts).unwrap());
        assert!(out.is_some());
        assert_eq!(out, in_);
    }

    // --- scan_*_edges_at snapshot reads ---

    #[test]
    fn scan_out_edges_at_returns_only_versions_at_or_before_ts() {
        let (_d, engine) = open();
        let e_v1 = edge(1, 2, "FRIEND", 0.1);
        let e_v2 = edge(1, 2, "FRIEND", 0.5);
        put_versioned_edge(&engine, &e_v1, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &e_v2, Hlc::new(20, 0)).unwrap();

        // Before any version -> empty.
        assert!(scan_out_edges_at(&engine, 1, Hlc::new(5, 0))
            .unwrap()
            .is_empty());
        // Between v1 and v2 -> v1 only.
        let mid = scan_out_edges_at(&engine, 1, Hlc::new(15, 0)).unwrap();
        assert_eq!(mid, vec![e_v1.clone()]);
        // After v2 -> v2 wins (latest <= ts).
        let after = scan_out_edges_at(&engine, 1, Hlc::new(25, 0)).unwrap();
        assert_eq!(after, vec![e_v2]);
    }

    #[test]
    fn scan_out_edges_at_skips_tombstoned_identities() {
        let (_d, engine) = open();
        let alive = edge(1, 2, "FRIEND", 0.5);
        let dead = edge(1, 3, "FRIEND", 0.7);
        put_versioned_edge(&engine, &alive, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &dead, Hlc::new(10, 0)).unwrap();
        // Tombstone the second identity at ts=20.
        delete_versioned_edge(&engine, 1, "FRIEND", 3, Hlc::new(20, 0)).unwrap();

        // At ts=15, both visible.
        let early = scan_out_edges_at(&engine, 1, Hlc::new(15, 0)).unwrap();
        assert_eq!(early.len(), 2);
        // At ts=25, only the live one.
        let late = scan_out_edges_at(&engine, 1, Hlc::new(25, 0)).unwrap();
        assert_eq!(late, vec![alive]);
    }

    #[test]
    fn scan_out_edges_at_does_not_leak_across_from_prefix() {
        let (_d, engine) = open();
        let e1 = edge(1, 2, "FRIEND", 0.5);
        let e2 = edge(2, 3, "FRIEND", 0.5);
        put_versioned_edge(&engine, &e1, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &e2, Hlc::new(10, 0)).unwrap();

        let from1 = scan_out_edges_at(&engine, 1, Hlc::new(100, 0)).unwrap();
        assert_eq!(from1, vec![e1]);
    }

    #[test]
    fn scan_out_edges_at_groups_multiple_versions_per_identity() {
        // Two identities under the same `from`, each with three
        // versions. scan_out_edges_at should pick the latest visible
        // per identity (not the latest overall) and emit one row per
        // identity.
        let (_d, engine) = open();
        let a1 = edge(1, 2, "FRIEND", 0.1);
        let a2 = edge(1, 2, "FRIEND", 0.2);
        let a3 = edge(1, 2, "FRIEND", 0.3);
        let b1 = edge(1, 5, "FRIEND", 0.4);
        let b2 = edge(1, 5, "FRIEND", 0.5);
        let b3 = edge(1, 5, "FRIEND", 0.6);
        put_versioned_edge(&engine, &a1, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &a2, Hlc::new(20, 0)).unwrap();
        put_versioned_edge(&engine, &a3, Hlc::new(30, 0)).unwrap();
        put_versioned_edge(&engine, &b1, Hlc::new(11, 0)).unwrap();
        put_versioned_edge(&engine, &b2, Hlc::new(21, 0)).unwrap();
        put_versioned_edge(&engine, &b3, Hlc::new(31, 0)).unwrap();

        // Snapshot at ts=25 -> a2 (latest a-version <= 25) + b2.
        let mut snap = scan_out_edges_at(&engine, 1, Hlc::new(25, 0)).unwrap();
        snap.sort_by_key(|e| e.to);
        assert_eq!(snap, vec![a2, b2]);
    }

    #[test]
    fn scan_in_edges_at_uses_mirror_cf_and_returns_pre_state() {
        let (_d, engine) = open();
        // Build incoming edges to vertex 100: from 1, 2, 3.
        let e1 = edge(1, 100, "FRIEND", 0.1);
        let e2 = edge(2, 100, "FRIEND", 0.2);
        let e3 = edge(3, 100, "FRIEND", 0.3);
        put_versioned_edge(&engine, &e1, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &e2, Hlc::new(20, 0)).unwrap();
        put_versioned_edge(&engine, &e3, Hlc::new(30, 0)).unwrap();

        // Snapshot at ts=15 -> only e1 visible.
        let early = scan_in_edges_at(&engine, 100, Hlc::new(15, 0)).unwrap();
        assert_eq!(early, vec![e1.clone()]);
        // Snapshot at ts=25 -> e1 + e2.
        let mut mid = scan_in_edges_at(&engine, 100, Hlc::new(25, 0)).unwrap();
        mid.sort_by_key(|e| e.from);
        assert_eq!(mid, vec![e1.clone(), e2.clone()]);
        // Snapshot at ts=u64::MAX -> all three.
        let mut late = scan_in_edges_at(&engine, 100, Hlc::new(u64::MAX, 0)).unwrap();
        late.sort_by_key(|e| e.from);
        assert_eq!(late, vec![e1, e2, e3]);
    }

    #[test]
    fn scan_in_edges_at_skips_tombstoned_identities() {
        let (_d, engine) = open();
        let alive = edge(1, 100, "FRIEND", 0.1);
        let later_dead = edge(2, 100, "FRIEND", 0.2);
        put_versioned_edge(&engine, &alive, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &later_dead, Hlc::new(10, 0)).unwrap();
        delete_versioned_edge(&engine, 2, "FRIEND", 100, Hlc::new(20, 0)).unwrap();

        // At ts=25 only the alive one remains.
        let snap = scan_in_edges_at(&engine, 100, Hlc::new(25, 0)).unwrap();
        assert_eq!(snap, vec![alive]);
    }

    #[test]
    fn scan_in_edges_at_sees_concurrent_writes_through_mirror() {
        // Regression for the motivation: live-CF scans miss
        // edges that were soft-deleted before "now" but visible at
        // the snapshot ts. The mirror+MVCC scan resolves them.
        let (_d, engine) = open();
        let e = edge(1, 100, "FRIEND", 0.5);
        engine.upsert_edge(&e, Hlc::new(10, 0)).unwrap();
        // Soft-delete writes a tombstone at ts=20 in both MVCC CFs.
        engine
            .soft_delete_edge(
                1,
                "FRIEND",
                100,
                Hlc::new(20, 0),
                std::time::Duration::from_secs(60),
            )
            .unwrap();

        // Snapshot at ts=15 still sees the edge through scan_in_edges_at.
        let pre = scan_in_edges_at(&engine, 100, Hlc::new(15, 0)).unwrap();
        assert_eq!(pre, vec![e]);
        // Snapshot at ts=25 sees the tombstone -> empty.
        let post = scan_in_edges_at(&engine, 100, Hlc::new(25, 0)).unwrap();
        assert!(post.is_empty());
    }

    #[test]
    fn scan_at_results_match_get_edge_at_per_identity() {
        // Cross-check: for every identity scan returns, get_edge_at
        // at the same ts must return Some(edge), and identities not
        // returned must yield None.
        let (_d, engine) = open();
        let a = edge(1, 2, "FRIEND", 0.1);
        let b = edge(1, 3, "FRIEND", 0.2);
        put_versioned_edge(&engine, &a, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &b, Hlc::new(10, 0)).unwrap();
        delete_versioned_edge(&engine, 1, "FRIEND", 3, Hlc::new(20, 0)).unwrap();

        let snap = scan_out_edges_at(&engine, 1, Hlc::new(25, 0)).unwrap();
        for e in &snap {
            let single = get_edge_at(&engine, e.from, &e.edge_type, e.to, Hlc::new(25, 0))
                .unwrap()
                .unwrap();
            assert_eq!(&single, e);
        }
        // Identity (1, FRIEND, 3) was tombstoned - must not appear.
        assert!(!snap.iter().any(|e| e.to == 3));
        let dead = get_edge_at(&engine, 1, "FRIEND", 3, Hlc::new(25, 0)).unwrap();
        assert!(dead.is_none());
    }

    #[test]
    fn bulk_load_edges_keeps_mirror_in_sync() {
        let (dir, engine) = open();
        let scratch = dir.path().join("scratch");
        std::fs::create_dir_all(&scratch).unwrap();
        let edges = vec![
            edge(1, 2, "FRIEND", 0.5),
            edge(1, 3, "FRIEND", 0.6),
            edge(7, 9, "FOLLOWS", 0.1),
        ];
        let load_ts = Hlc::new(99, 0);
        engine
            .bulk_load_edges(edges.iter().cloned(), load_ts, &scratch)
            .unwrap();

        for e in &edges {
            let out_key = edge_mvcc_key(e.from, &e.edge_type, e.to, load_ts).unwrap();
            let in_key = edge_mvcc_in_key(e.to, &e.edge_type, e.from, load_ts).unwrap();
            let out = read_raw_mvcc_edge(&engine, &out_key).expect("bulk-loaded out row");
            let in_ = read_raw_mvcc_edge_in(&engine, &in_key).expect("bulk-loaded in row");
            assert_eq!(out, in_);
        }
    }

    // --- retention ---

    fn make_versions(hlcs: &[Hlc]) -> Vec<(Hlc, Box<[u8]>)> {
        hlcs.iter()
            .map(|h| (*h, Box::from([0u8; 0].as_ref())))
            .collect()
    }

    #[test]
    fn retention_keeps_newest_below_watermark() {
        let versions = make_versions(&[Hlc::new(5, 0), Hlc::new(15, 0), Hlc::new(25, 0)]);
        let ret = MvccRetention {
            watermark: Hlc::new(20, 0),
            min_versions_to_keep: 1,
        };
        // Newest-below-watermark is v@15 (index 1). Prune index 0.
        let prunable: Vec<_> = select_prunable(&versions, ret).collect();
        assert_eq!(prunable.len(), 1);
    }

    #[test]
    fn retention_keeps_everything_when_all_after_watermark() {
        let versions = make_versions(&[Hlc::new(30, 0), Hlc::new(40, 0)]);
        let ret = MvccRetention {
            watermark: Hlc::new(10, 0),
            min_versions_to_keep: 0,
        };
        assert_eq!(select_prunable(&versions, ret).count(), 0);
    }

    #[test]
    fn retention_respects_min_versions_floor() {
        let versions = make_versions(&[Hlc::new(5, 0), Hlc::new(15, 0), Hlc::new(25, 0)]);
        let ret = MvccRetention {
            watermark: Hlc::new(u64::MAX, 0), // would prune everything but the last
            min_versions_to_keep: 3,
        };
        assert_eq!(select_prunable(&versions, ret).count(), 0);
    }

    #[test]
    fn prune_drops_old_vertex_versions_and_preserves_snapshot_reads() {
        let (_d, engine) = open();
        let v1 = vertex(1, "v1");
        let v2 = vertex(1, "v2");
        let v3 = vertex(1, "v3");
        put_versioned_vertex(&engine, 1, Hlc::new(10, 0), Some(&v1)).unwrap();
        put_versioned_vertex(&engine, 1, Hlc::new(20, 0), Some(&v2)).unwrap();
        put_versioned_vertex(&engine, 1, Hlc::new(30, 0), Some(&v3)).unwrap();

        let report = engine
            .prune_mvcc_before(MvccRetention {
                watermark: Hlc::new(25, 0),
                min_versions_to_keep: 1,
            })
            .unwrap();
        assert_eq!(report.vertices_deleted, 1, "only v1 should be pruned");

        // Post-prune: reads at/after watermark (25) still resolve to v2 or v3.
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(25, 0))
                .unwrap()
                .unwrap(),
            v2
        );
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(30, 0))
                .unwrap()
                .unwrap(),
            v3
        );
        // And a read below watermark now sees the retained v2 (v1 is gone).
        assert_eq!(
            engine
                .get_vertex_as_of(1, Hlc::new(20, 0))
                .unwrap()
                .unwrap(),
            v2
        );
    }

    #[test]
    fn prune_drops_old_edge_versions() {
        let (_d, engine) = open();
        let e1 = edge(1, 2, "FRIEND", 0.1);
        let e2 = edge(1, 2, "FRIEND", 0.2);
        let e3 = edge(1, 2, "FRIEND", 0.3);
        put_versioned_edge(&engine, &e1, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &e2, Hlc::new(20, 0)).unwrap();
        put_versioned_edge(&engine, &e3, Hlc::new(30, 0)).unwrap();

        let report = engine
            .prune_mvcc_before(MvccRetention {
                watermark: Hlc::new(25, 0),
                min_versions_to_keep: 1,
            })
            .unwrap();
        assert_eq!(report.edges_deleted, 1);

        assert_eq!(
            engine
                .get_edge_as_of(1, "FRIEND", 2, Hlc::new(25, 0))
                .unwrap()
                .unwrap(),
            e2
        );
    }

    // --- mirror backfill ---

    fn count_rows_in_cf(engine: &BedrockEngine, cf: &rocksdb::ColumnFamily) -> usize {
        // edge CFs carry a prefix extractor; use the
        // cross-prefix iterator so this generic helper works for any
        // CF the tests pass in.
        engine.full_iterator_cf(cf).count()
    }

    /// Reset the engine into a "pre-mirror" state: drop every row
    /// from `CF_MVCC_EDGES_IN` and clear the backfill marker. The
    /// out-side keeps its rows. Used to exercise the backfill path
    /// after the open-time call has already cleared its work.
    fn rewind_to_pre_mirror(engine: &BedrockEngine) {
        let in_cf = engine.cf_mvcc_edges_in().unwrap();
        let meta_cf = engine.cf_engine_meta().unwrap();
        let mut batch = WriteBatch::default();
        // cross-prefix sweep - `CF_MVCC_EDGES_IN` is
        // prefix-extracted, so a plain `iterator_cf(.., Start)`
        // would clear only the first `to` bin.
        for item in engine.full_iterator_cf(in_cf) {
            let (k, _) = item.unwrap();
            batch.delete_cf(in_cf, k);
        }
        batch.delete_cf(meta_cf, MIRROR_BACKFILL_MARKER);
        engine.inner_db().write(batch).unwrap();
    }

    #[test]
    fn backfill_is_noop_on_fresh_db() {
        // Fresh open() already runs the backfill (over an empty out
        // CF) and writes the marker. Re-running it must be a no-op.
        let (_d, engine) = open();
        let n = backfill_mvcc_edges_in_mirror(&engine).unwrap();
        assert_eq!(n, 0);
    }

    #[test]
    fn backfill_populates_mirror_from_existing_out_rows() {
        let (_d, engine) = open();
        let edges = [
            edge(1, 2, "FRIEND", 0.1),
            edge(1, 3, "FRIEND", 0.2),
            edge(7, 9, "FOLLOWS", 0.3),
        ];
        for e in &edges {
            put_versioned_edge(&engine, e, Hlc::new(10, 0)).unwrap();
        }
        // Simulate an instance that pre-dates the mirror CF.
        rewind_to_pre_mirror(&engine);
        assert_eq!(
            count_rows_in_cf(&engine, engine.cf_mvcc_edges_in().unwrap()),
            0
        );

        let n = backfill_mvcc_edges_in_mirror(&engine).unwrap();
        assert_eq!(n, edges.len());
        assert_eq!(
            count_rows_in_cf(&engine, engine.cf_mvcc_edges().unwrap()),
            count_rows_in_cf(&engine, engine.cf_mvcc_edges_in().unwrap()),
            "mirror has the same row count as out"
        );
        // Per-row mirror invariant after backfill.
        for e in &edges {
            let out_key = edge_mvcc_key(e.from, &e.edge_type, e.to, Hlc::new(10, 0)).unwrap();
            let in_key = edge_mvcc_in_key(e.to, &e.edge_type, e.from, Hlc::new(10, 0)).unwrap();
            let out = engine
                .inner_db()
                .get_cf(engine.cf_mvcc_edges().unwrap(), &out_key)
                .unwrap();
            let in_ = engine
                .inner_db()
                .get_cf(engine.cf_mvcc_edges_in().unwrap(), &in_key)
                .unwrap();
            assert_eq!(out, in_);
        }
    }

    #[test]
    fn backfill_is_idempotent_on_repeated_runs() {
        let (_d, engine) = open();
        for from in 1u64..=5 {
            put_versioned_edge(
                &engine,
                &edge(from, from + 100, "FRIEND", 0.5),
                Hlc::new(10, 0),
            )
            .unwrap();
        }
        rewind_to_pre_mirror(&engine);
        let n1 = backfill_mvcc_edges_in_mirror(&engine).unwrap();
        let n2 = backfill_mvcc_edges_in_mirror(&engine).unwrap();
        let n3 = backfill_mvcc_edges_in_mirror(&engine).unwrap();
        assert_eq!(n1, 5);
        assert_eq!(n2, 0, "marker present -> no-op");
        assert_eq!(n3, 0);
    }

    #[test]
    fn backfill_runs_at_engine_open_for_pre_mirror_dbs() {
        // Persist the data path: rewind to pre-mirror, drop the
        // engine handle, reopen - backfill must repair the mirror.
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = BedrockEngine::open(dir.path()).unwrap();
            for from in 1u64..=3 {
                put_versioned_edge(&engine, &edge(from, 99, "FOLLOWS", 0.1), Hlc::new(10, 0))
                    .unwrap();
            }
            rewind_to_pre_mirror(&engine);
        } // drop closes the DB

        let engine = BedrockEngine::open(dir.path()).unwrap();
        // After reopen, the mirror is fully repaired without any
        // explicit caller intervention.
        let mirror_count = count_rows_in_cf(&engine, engine.cf_mvcc_edges_in().unwrap());
        let out_count = count_rows_in_cf(&engine, engine.cf_mvcc_edges().unwrap());
        assert_eq!(mirror_count, out_count);
        // scan_in_edges_at sees the pre-mirror rows.
        let snap = scan_in_edges_at(&engine, 99, Hlc::new(100, 0)).unwrap();
        assert_eq!(snap.len(), 3);
    }

    #[test]
    fn backfill_handles_tombstones_unchanged() {
        let (_d, engine) = open();
        let e = edge(1, 2, "FRIEND", 0.5);
        put_versioned_edge(&engine, &e, Hlc::new(10, 0)).unwrap();
        delete_versioned_edge(&engine, 1, "FRIEND", 2, Hlc::new(20, 0)).unwrap();
        rewind_to_pre_mirror(&engine);
        let n = backfill_mvcc_edges_in_mirror(&engine).unwrap();
        assert_eq!(n, 2);
        // Tombstone preserved on mirror side too.
        let in_tomb_key = edge_mvcc_in_key(2, "FRIEND", 1, Hlc::new(20, 0)).unwrap();
        let val = engine
            .inner_db()
            .get_cf(engine.cf_mvcc_edges_in().unwrap(), &in_tomb_key)
            .unwrap()
            .unwrap();
        assert_eq!(val, vec![TAG_TOMBSTONE]);
    }

    #[test]
    fn prune_keeps_mvcc_edges_in_mirror_in_sync() {
        // prune_mvcc_before deletes from both CF_MVCC_EDGES
        // and CF_MVCC_EDGES_IN. After the sweep, the mirror invariant
        // still holds: every remaining out row has a matching in row,
        // and every pruned row is gone from both CFs.
        let (_d, engine) = open();
        let e1 = edge(1, 2, "FRIEND", 0.1);
        let e2 = edge(1, 2, "FRIEND", 0.2);
        let e3 = edge(1, 2, "FRIEND", 0.3);
        put_versioned_edge(&engine, &e1, Hlc::new(10, 0)).unwrap();
        put_versioned_edge(&engine, &e2, Hlc::new(20, 0)).unwrap();
        put_versioned_edge(&engine, &e3, Hlc::new(30, 0)).unwrap();

        let report = engine
            .prune_mvcc_before(MvccRetention {
                watermark: Hlc::new(25, 0),
                min_versions_to_keep: 1,
            })
            .unwrap();
        assert_eq!(report.edges_deleted, 1);

        // Old version (ts=10) gone from both CFs.
        let pruned_out = edge_mvcc_key(1, "FRIEND", 2, Hlc::new(10, 0)).unwrap();
        let pruned_in = edge_mvcc_in_key(2, "FRIEND", 1, Hlc::new(10, 0)).unwrap();
        assert!(engine
            .inner_db()
            .get_cf(engine.cf_mvcc_edges().unwrap(), &pruned_out)
            .unwrap()
            .is_none());
        assert!(engine
            .inner_db()
            .get_cf(engine.cf_mvcc_edges_in().unwrap(), &pruned_in)
            .unwrap()
            .is_none());

        // Surviving versions (ts=20, 30) present in both CFs.
        for ts in &[Hlc::new(20, 0), Hlc::new(30, 0)] {
            let out_key = edge_mvcc_key(1, "FRIEND", 2, *ts).unwrap();
            let in_key = edge_mvcc_in_key(2, "FRIEND", 1, *ts).unwrap();
            let out_val = engine
                .inner_db()
                .get_cf(engine.cf_mvcc_edges().unwrap(), &out_key)
                .unwrap();
            let in_val = engine
                .inner_db()
                .get_cf(engine.cf_mvcc_edges_in().unwrap(), &in_key)
                .unwrap();
            assert!(out_val.is_some(), "out row at ts={ts:?} should survive");
            assert_eq!(
                out_val, in_val,
                "mirror invariant: post-prune values must match at ts={ts:?}"
            );
        }

        // Snapshot read at the watermark still returns the right
        // version through both APIs.
        assert_eq!(
            engine
                .get_edge_as_of(1, "FRIEND", 2, Hlc::new(25, 0))
                .unwrap()
                .unwrap(),
            e2.clone()
        );
        let in_snap = scan_in_edges_at(&engine, 2, Hlc::new(25, 0)).unwrap();
        assert_eq!(in_snap, vec![e2]);
    }

    #[test]
    fn prune_keeps_mirror_in_sync_across_multiple_identities() {
        // Two distinct identities; each has one pre-watermark version
        // strictly older than the newest <= watermark, so the prune
        // pass should drop exactly one row per identity, paired across
        // both CFs. Regression for the mirror-key computation in the
        // prune loop (must use per-row identity, not the iterator's
        // most-recent identity).
        let (_d, engine) = open();
        let a_old = edge(1, 2, "FRIEND", 0.1);
        let a_mid = edge(1, 2, "FRIEND", 0.2);
        let a_new = edge(1, 2, "FRIEND", 0.3);
        let b_old = edge(1, 5, "FRIEND", 0.4);
        let b_mid = edge(1, 5, "FRIEND", 0.5);
        let b_new = edge(1, 5, "FRIEND", 0.6);
        put_versioned_edge(&engine, &a_old, Hlc::new(5, 0)).unwrap();
        put_versioned_edge(&engine, &a_mid, Hlc::new(12, 0)).unwrap();
        put_versioned_edge(&engine, &a_new, Hlc::new(20, 0)).unwrap();
        put_versioned_edge(&engine, &b_old, Hlc::new(6, 0)).unwrap();
        put_versioned_edge(&engine, &b_mid, Hlc::new(13, 0)).unwrap();
        put_versioned_edge(&engine, &b_new, Hlc::new(21, 0)).unwrap();

        let report = engine
            .prune_mvcc_before(MvccRetention {
                watermark: Hlc::new(15, 0),
                min_versions_to_keep: 1,
            })
            .unwrap();
        // Per identity: keep newest <= 15 (a_mid / b_mid) + newer
        // (a_new / b_new); drop older (a_old / b_old). 2 total.
        assert_eq!(report.edges_deleted, 2);

        // Old rows gone from both CFs (mirror invariant).
        for (from, to, ts) in &[(1u64, 2u64, Hlc::new(5, 0)), (1, 5, Hlc::new(6, 0))] {
            let out_key = edge_mvcc_key(*from, "FRIEND", *to, *ts).unwrap();
            let in_key = edge_mvcc_in_key(*to, "FRIEND", *from, *ts).unwrap();
            assert!(engine
                .inner_db()
                .get_cf(engine.cf_mvcc_edges().unwrap(), &out_key)
                .unwrap()
                .is_none());
            assert!(engine
                .inner_db()
                .get_cf(engine.cf_mvcc_edges_in().unwrap(), &in_key)
                .unwrap()
                .is_none());
        }

        // Snapshot reads at watermark still resolve correctly.
        let mut snap = scan_out_edges_at(&engine, 1, Hlc::new(15, 0)).unwrap();
        snap.sort_by_key(|e| e.to);
        assert_eq!(snap, vec![a_mid.clone(), b_mid.clone()]);
        let in_snap_a = scan_in_edges_at(&engine, 2, Hlc::new(15, 0)).unwrap();
        let in_snap_b = scan_in_edges_at(&engine, 5, Hlc::new(15, 0)).unwrap();
        assert_eq!(in_snap_a, vec![a_mid]);
        assert_eq!(in_snap_b, vec![b_mid]);
    }

    #[test]
    fn prune_is_noop_with_keep_all() {
        let (_d, engine) = open();
        let v = vertex(1, "x");
        put_versioned_vertex(&engine, 1, Hlc::new(10, 0), Some(&v)).unwrap();
        let report = engine.prune_mvcc_before(MvccRetention::keep_all()).unwrap();
        assert_eq!(report, PruneReport::default());
    }

    // Compile-time sanity: the re-exported CF names resolve.
    #[test]
    fn cf_name_reexports_are_stable() {
        assert_eq!(CF_MVCC_VERTICES_NAME, crate::cf::CF_MVCC_VERTICES);
        assert_eq!(CF_MVCC_EDGES_NAME, crate::cf::CF_MVCC_EDGES);
    }
}
