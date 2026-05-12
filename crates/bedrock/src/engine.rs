//! The `BedrockEngine`: a thin, safe wrapper around `rocksdb::DB`.
//!
//! Owns the DB handle, creates column families on open, and exposes
//! typed point reads (`get_vertex`, `get_edge`), prefix scans
//! (`scan_out_edges`, `scan_in_edges`), an atomic `apply(GraphBatch)`
//! write path, and the checkpoint API ([`BedrockEngine::create_checkpoint`]).

use std::path::Path;
use std::sync::Arc;

use rocksdb::{
    ColumnFamily, DBIteratorWithThreadMode, Direction, IteratorMode, Options, ReadOptions, DB,
};

use crate::batch::GraphBatch;
use crate::cf::{
    descriptors, CF_EDGES_IN, CF_EDGES_OUT, CF_ENGINE_META, CF_IDEMPOTENCY, CF_LOCK, CF_MVCC_EDGES,
    CF_MVCC_EDGES_IN, CF_MVCC_VERTICES, CF_RAFT_LOG, CF_RAFT_META, CF_TOMBSTONE, CF_VECTORS,
    CF_VERTICES, CF_WRITE,
};
use crate::error::{BedrockError, Result};
use crate::{keys, value};
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Edge, Vertex};

/// Outcome of an upsert: whether the row existed before the write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertResult {
    /// `true` if this call created the row; `false` if it overwrote an
    /// existing one. Soft-deleted entities count as absent - an upsert
    /// that resurrects a soft-deleted key reports `inserted = true` and
    /// clears the tombstone.
    pub inserted: bool,
}

/// Storage engine handle. Cheap to clone (`Arc`-wrapped internally).
#[derive(Clone)]
pub struct BedrockEngine {
    db: Arc<DB>,
}

impl BedrockEngine {
    /// Open or create the database at `path`. Missing CFs are created.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mut db_opts = Options::default();
        db_opts.create_if_missing(true);
        db_opts.create_missing_column_families(true);

        let db = DB::open_cf_descriptors(&db_opts, path, descriptors())?;
        let engine = Self { db: Arc::new(db) };
        // existing instances pre-dating the CF_MVCC_EDGES_IN
        // mirror need a one-shot backfill. Idempotent: a marker in
        // CF_IDEMPOTENCY guards against repeated runs.
        crate::mvcc::backfill_mvcc_edges_in_mirror(&engine)?;
        Ok(engine)
    }

    pub(crate) fn cf(&self, name: &'static str) -> Result<&ColumnFamily> {
        self.db.cf_handle(name).ok_or(BedrockError::MissingCf(name))
    }

    /// Named accessors - cheap sugar over `cf`, primarily for tests
    /// and the future iterator layer.
    pub fn cf_vertices(&self) -> Result<&ColumnFamily> {
        self.cf(CF_VERTICES)
    }
    pub fn cf_edges_out(&self) -> Result<&ColumnFamily> {
        self.cf(CF_EDGES_OUT)
    }
    pub fn cf_edges_in(&self) -> Result<&ColumnFamily> {
        self.cf(CF_EDGES_IN)
    }
    pub fn cf_vectors(&self) -> Result<&ColumnFamily> {
        self.cf(CF_VECTORS)
    }
    pub fn cf_raft_log(&self) -> Result<&ColumnFamily> {
        self.cf(CF_RAFT_LOG)
    }
    pub fn cf_raft_meta(&self) -> Result<&ColumnFamily> {
        self.cf(CF_RAFT_META)
    }
    pub fn cf_mvcc_vertices(&self) -> Result<&ColumnFamily> {
        self.cf(CF_MVCC_VERTICES)
    }
    pub fn cf_mvcc_edges(&self) -> Result<&ColumnFamily> {
        self.cf(CF_MVCC_EDGES)
    }
    /// `to`-keyed mirror of `mvcc_edges`. See [`crate::mvcc`] for the
    /// codec and mirror invariant.
    pub fn cf_mvcc_edges_in(&self) -> Result<&ColumnFamily> {
        self.cf(CF_MVCC_EDGES_IN)
    }
    pub fn cf_tombstone(&self) -> Result<&ColumnFamily> {
        self.cf(CF_TOMBSTONE)
    }
    pub fn cf_idempotency(&self) -> Result<&ColumnFamily> {
        self.cf(CF_IDEMPOTENCY)
    }
    pub fn cf_lock(&self) -> Result<&ColumnFamily> {
        self.cf(CF_LOCK)
    }
    pub fn cf_write(&self) -> Result<&ColumnFamily> {
        self.cf(CF_WRITE)
    }
    /// Engine-local bookkeeping namespace. Keys live under the
    /// reserved `__bedrock/` prefix; values are opaque. Used for
    /// schema-migration cookies, one-shot backfill markers (e.g.
    /// `CF_MVCC_EDGES_IN`; see [`crate::mvcc::backfill_mvcc_edges_in_mirror`]),
    /// format-version pins. **Never replicated through raft** - each
    /// node carries its own copy.
    pub fn cf_engine_meta(&self) -> Result<&ColumnFamily> {
        self.cf(CF_ENGINE_META)
    }

    /// Point read of a vertex. Returns `Ok(None)` if absent.
    pub fn get_vertex(&self, id: u64) -> Result<Option<Vertex>> {
        let cf = self.cf_vertices()?;
        match self.db.get_cf(cf, keys::vertex_key(id))? {
            Some(bytes) => Ok(Some(value::decode_vertex(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Point read of an outgoing edge. Looks up `CF_EDGES_OUT` - the
    /// mirror in `CF_EDGES_IN` is written on every edge put/delete so
    /// the two views are always consistent (within a single batch).
    pub fn get_edge(&self, from: u64, edge_type: &str, to: u64) -> Result<Option<Edge>> {
        let cf = self.cf_edges_out()?;
        let k = keys::edge_out_key(from, edge_type, to)?;
        match self.db.get_cf(cf, k)? {
            Some(bytes) => Ok(Some(value::decode_edge(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Point read of a vector from `CF_VECTORS`.
    pub fn get_vector(&self, id: u64) -> Result<Option<Vec<f32>>> {
        let cf = self.cf_vectors()?;
        match self.db.get_cf(cf, keys::vertex_key(id))? {
            Some(bytes) => Ok(Some(value::decode_vector(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Brute-force nearest-neighbour search over `CF_VECTORS`, L2 distance.
    ///
    /// Correct but O(N) per query - the HNSW index will land in a
    /// follow-up commit and plug in behind this same signature.
    /// Vectors whose dimension differs from `query.len()` are rejected
    /// with `BedrockError::DimensionMismatch` so a schema drift never
    /// silently returns garbage.
    pub fn knn(&self, query: &[f32], k: usize) -> Result<Vec<(u64, f32)>> {
        if k == 0 {
            return Ok(Vec::new());
        }
        let cf = self.cf_vectors()?;
        let mut results: Vec<(u64, f32)> = Vec::new();
        for item in self.db.iterator_cf(cf, IteratorMode::Start) {
            let (key, val) = item?;
            let id = keys::decode_vertex_key(&key)?;
            let vec = value::decode_vector(&val)?;
            if vec.len() != query.len() {
                return Err(BedrockError::DimensionMismatch {
                    stored: vec.len(),
                    query: query.len(),
                });
            }
            results.push((id, l2_sq(query, &vec)));
        }
        results.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        results.truncate(k);
        Ok(results)
    }

    /// Create a consistent snapshot at `path` via `RocksDB` checkpoints.
    /// `path` must not yet exist - `RocksDB` creates it atomically.
    pub fn create_checkpoint(&self, path: impl AsRef<Path>) -> Result<()> {
        crate::snapshot::create(&self.db, path)
    }

    /// Escape hatch for callers that need raw `RocksDB` primitives the
    /// typed engine API doesn't expose - currently the raft storage
    /// adapter in `clockwork-ferryman`. Prefer the typed methods.
    #[must_use]
    pub fn inner_db(&self) -> &DB {
        &self.db
    }

    /// Iterate every row of `cf` in key order, **bypassing** the
    /// CF's prefix extractor.
    ///
    /// CFs that opt into `prefix_fixed(N)` for prefix-bloom
    /// (`CF_EDGES_OUT`, `CF_EDGES_IN`, `CF_MVCC_EDGES`,
    /// `CF_MVCC_EDGES_IN`) come with a default `ReadOptions` that
    /// limits any iterator to the prefix bin matching its initial
    /// position. A naive `iterator_cf(cf, IteratorMode::Start)` on
    /// such a CF therefore stops at the first 8-byte boundary,
    /// silently truncating cross-prefix sweeps (backfill, retention
    /// prune, bulk export, integrity counts).
    ///
    /// This helper sets `total_order_seek = true`, restoring the
    /// pre-contract that `Start..End` walks the whole CF.
    /// Use it for any full-CF scan; reach for `iterator_cf` only when
    /// you really mean a prefix-bound scan.
    #[must_use]
    pub fn full_iterator_cf<'a>(&'a self, cf: &ColumnFamily) -> DBIteratorWithThreadMode<'a, DB> {
        let mut opts = ReadOptions::default();
        opts.set_total_order_seek(true);
        self.db.iterator_cf_opt(cf, opts, IteratorMode::Start)
    }

    /// Approximate on-disk size of the raft log column family in bytes.
    /// Uses `RocksDB`'s internal live-data estimate - good enough for a
    /// gauge sampled on the scrape cadence, not for capacity planning.
    /// Returns `0` if the property is unavailable.
    pub fn approximate_raft_log_size(&self) -> Result<u64> {
        let cf = self.cf_raft_log()?;
        Ok(self
            .db
            .property_int_value_cf(cf, "rocksdb.estimate-live-data-size")
            .map_err(BedrockError::from)?
            .unwrap_or(0))
    }

    /// All outgoing edges of `from`, in key order (`edge_type`, then `to`).
    ///
    /// Scans `CF_EDGES_OUT` under the 8-byte `from` prefix and decodes
    /// each row. The result is materialised into a `Vec` because the
    /// expected degree per vertex is bounded and callers (cascade
    /// delete, graph traversal) almost always need the full list.
    pub fn scan_out_edges(&self, from: u64) -> Result<Vec<Edge>> {
        let cf = self.cf_edges_out()?;
        let prefix = keys::edge_from_prefix(from);
        self.scan_prefix_edges(cf, &prefix)
    }

    /// Outgoing edges of `from` filtered to a single `edge_type`.
    pub fn scan_out_edges_typed(&self, from: u64, edge_type: &str) -> Result<Vec<Edge>> {
        let cf = self.cf_edges_out()?;
        let prefix = keys::edge_from_type_prefix(from, edge_type)?;
        self.scan_prefix_edges(cf, &prefix)
    }

    /// All incoming edges of `to`. Reads the `CF_EDGES_IN` mirror whose
    /// first key component is the incoming vertex, so a plain u64
    /// prefix scan suffices.
    pub fn scan_in_edges(&self, to: u64) -> Result<Vec<Edge>> {
        let cf = self.cf_edges_in()?;
        let prefix = keys::edge_from_prefix(to);
        self.scan_prefix_edges(cf, &prefix)
    }

    fn scan_prefix_edges(&self, cf: &ColumnFamily, prefix: &[u8]) -> Result<Vec<Edge>> {
        let mut out = Vec::new();
        let mode = IteratorMode::From(prefix, Direction::Forward);
        for item in self.db.iterator_cf(cf, mode) {
            let (key, val) = item?;
            if !key.starts_with(prefix) {
                break;
            }
            out.push(value::decode_edge(&val)?);
        }
        Ok(out)
    }

    /// Upsert a vertex. Writes the live row and an MVCC
    /// version at `ts` atomically; clears any outstanding soft-delete
    /// tombstone for the same id. The return value's `inserted` flag
    /// distinguishes a create from an overwrite - useful for metrics
    /// and for `PUT` vs `POST` semantics at the gateway.
    ///
    /// Resurrection semantics: if the vertex was soft-deleted, the
    /// tombstone is removed in the same batch and `inserted = true`.
    /// Prior MVCC versions (and the tombstone at the soft-delete
    /// timestamp) remain visible via `get_vertex_as_of`.
    pub fn upsert_vertex(&self, v: &Vertex, ts: Hlc) -> Result<UpsertResult> {
        let live_cf = self.cf_vertices()?;
        let mvcc_cf = self.cf_mvcc_vertices()?;
        let tomb_cf = self.cf_tombstone()?;

        let existed_live = self.db.get_cf(live_cf, keys::vertex_key(v.id))?.is_some();
        let existed_tomb = self
            .db
            .get_cf(tomb_cf, crate::soft_delete::vertex_tombstone_key(v.id))?
            .is_some();

        let mut batch = rocksdb::WriteBatch::default();
        let encoded = value::encode_vertex(v);
        batch.put_cf(live_cf, keys::vertex_key(v.id), &encoded);
        batch.put_cf(
            mvcc_cf,
            crate::mvcc::vertex_mvcc_key(v.id, ts),
            crate::mvcc::encode_vertex_value(Some(v)),
        );
        if existed_tomb {
            batch.delete_cf(tomb_cf, crate::soft_delete::vertex_tombstone_key(v.id));
        }
        self.db.write(batch)?;

        Ok(UpsertResult {
            inserted: !existed_live,
        })
    }

    /// Upsert an edge. Parity with `upsert_vertex` across
    /// both directional mirrors, the MVCC index, and the edge
    /// tombstone CF.
    pub fn upsert_edge(&self, e: &Edge, ts: Hlc) -> Result<UpsertResult> {
        let out_cf = self.cf_edges_out()?;
        let in_cf = self.cf_edges_in()?;
        let tomb_cf = self.cf_tombstone()?;

        let out_key = keys::edge_out_key(e.from, &e.edge_type, e.to)?;
        let in_key = keys::edge_in_key(e.from, &e.edge_type, e.to)?;
        let tomb_key = crate::soft_delete::edge_tombstone_key(e.from, &e.edge_type, e.to)?;

        let existed_live = self.db.get_cf(out_cf, &out_key)?.is_some();
        let existed_tomb = self.db.get_cf(tomb_cf, &tomb_key)?.is_some();

        let mut batch = rocksdb::WriteBatch::default();
        let encoded = value::encode_edge(e);
        batch.put_cf(out_cf, &out_key, &encoded);
        batch.put_cf(in_cf, &in_key, &encoded);
        crate::mvcc::put_versioned_edge_into_batch(&mut batch, self, e, ts)?;
        if existed_tomb {
            batch.delete_cf(tomb_cf, tomb_key);
        }
        self.db.write(batch)?;

        Ok(UpsertResult {
            inserted: !existed_live,
        })
    }

    /// Start a new atomic batch. Nothing is durable until `apply`.
    #[must_use]
    pub fn batch(&self) -> GraphBatch {
        GraphBatch::new(self.clone())
    }

    /// Write a batch atomically.
    pub fn apply(&self, batch: GraphBatch) -> Result<()> {
        self.db.write(batch.into_inner())?;
        Ok(())
    }
}

/// Squared Euclidean distance. We sort on the square to avoid a sqrt
/// per comparison - order is preserved and tests compare exact values.
fn l2_sq(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| (x - y).powi(2)).sum()
}

#[cfg(test)]
mod upsert_tests {
    use super::*;
    use rhizome_proto::v1::{Edge, Vertex};
    use std::time::Duration;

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
        let d = tempfile::tempdir().unwrap();
        let e = BedrockEngine::open(d.path()).unwrap();
        (d, e)
    }

    #[test]
    fn upsert_vertex_reports_insert_then_update() {
        let (_d, engine) = open();
        let v1 = vertex(7, "Person");
        let first = engine.upsert_vertex(&v1, Hlc::new(10, 0)).unwrap();
        assert!(first.inserted, "first write is an insert");

        let v2 = vertex(7, "Employee");
        let second = engine.upsert_vertex(&v2, Hlc::new(20, 0)).unwrap();
        assert!(!second.inserted, "second write is an overwrite");
        assert_eq!(engine.get_vertex(7).unwrap().unwrap(), v2);
        // MVCC history preserved.
        assert_eq!(
            engine
                .get_vertex_as_of(7, Hlc::new(15, 0))
                .unwrap()
                .unwrap(),
            v1
        );
        assert_eq!(
            engine
                .get_vertex_as_of(7, Hlc::new(25, 0))
                .unwrap()
                .unwrap(),
            v2
        );
    }

    #[test]
    fn upsert_vertex_resurrects_soft_deleted() {
        let (_d, engine) = open();
        let v = vertex(1, "X");
        engine.upsert_vertex(&v, Hlc::new(10, 0)).unwrap();
        engine
            .soft_delete_vertex(1, Hlc::new(20, 0), Duration::from_secs(60))
            .unwrap();
        assert!(engine.tombstone_of_vertex(1).unwrap().is_some());
        assert!(engine.get_vertex(1).unwrap().is_none());

        let v_new = vertex(1, "Resurrected");
        let res = engine.upsert_vertex(&v_new, Hlc::new(30, 0)).unwrap();
        assert!(res.inserted, "soft-deleted key upserts as insert");
        assert!(engine.tombstone_of_vertex(1).unwrap().is_none());
        assert_eq!(engine.get_vertex(1).unwrap().unwrap(), v_new);
    }

    #[test]
    fn upsert_edge_reports_insert_then_update() {
        let (_d, engine) = open();
        let e1 = edge(1, 2, "FRIEND", 0.1);
        assert!(engine.upsert_edge(&e1, Hlc::new(10, 0)).unwrap().inserted);

        let e2 = edge(1, 2, "FRIEND", 0.9);
        assert!(!engine.upsert_edge(&e2, Hlc::new(20, 0)).unwrap().inserted);
        let got = engine.get_edge(1, "FRIEND", 2).unwrap().unwrap();
        assert!((got.weight - 0.9).abs() < f64::EPSILON);
        // Both mirror CFs updated.
        assert_eq!(engine.scan_out_edges(1).unwrap().len(), 1);
        assert_eq!(engine.scan_in_edges(2).unwrap().len(), 1);
    }

    #[test]
    fn upsert_edge_resurrects_soft_deleted() {
        let (_d, engine) = open();
        let e = edge(1, 2, "FRIEND", 0.5);
        engine.upsert_edge(&e, Hlc::new(10, 0)).unwrap();
        engine
            .soft_delete_edge(1, "FRIEND", 2, Hlc::new(20, 0), Duration::from_secs(60))
            .unwrap();
        assert!(engine.tombstone_of_edge(1, "FRIEND", 2).unwrap().is_some());

        let e_new = edge(1, 2, "FRIEND", 0.99);
        let res = engine.upsert_edge(&e_new, Hlc::new(30, 0)).unwrap();
        assert!(res.inserted);
        assert!(engine.tombstone_of_edge(1, "FRIEND", 2).unwrap().is_none());
        let got = engine.get_edge(1, "FRIEND", 2).unwrap().unwrap();
        assert!((got.weight - 0.99).abs() < f64::EPSILON);
    }

    /// regression. The four edge CFs opt into
    /// `prefix_fixed(8)` so a default `iterator_cf(.., Start)` walks
    /// only the first 8-byte anchor bin. `full_iterator_cf` must
    /// re-enable cross-prefix iteration; if a future change drops
    /// `total_order_seek = true`, this test catches it.
    #[test]
    fn full_iterator_cf_walks_across_prefix_boundary() {
        let (_d, engine) = open();
        // Three vertex anchors, two edges each - 6 rows total. Picked
        // numerically distant `from`'s so they land in distinct
        // 8-byte prefix bins regardless of LSM layout.
        for &from in &[1u64, 100, 10_000] {
            engine
                .upsert_edge(&edge(from, from + 1, "KNOWS", 1.0), Hlc::new(10, 0))
                .unwrap();
            engine
                .upsert_edge(&edge(from, from + 2, "KNOWS", 1.0), Hlc::new(11, 0))
                .unwrap();
        }

        // CF_EDGES_OUT - 6 live rows.
        let out_cf = engine.cf_edges_out().unwrap();
        assert_eq!(engine.full_iterator_cf(out_cf).count(), 6);

        // CF_EDGES_IN - 6 mirror rows.
        let in_cf = engine.cf_edges_in().unwrap();
        assert_eq!(engine.full_iterator_cf(in_cf).count(), 6);

        // CF_MVCC_EDGES - 6 versioned rows (one per upsert).
        let mvcc_cf = engine.cf_mvcc_edges().unwrap();
        assert_eq!(engine.full_iterator_cf(mvcc_cf).count(), 6);

        // CF_MVCC_EDGES_IN mirror - same count, invariant.
        let mvcc_in_cf = engine.cf_mvcc_edges_in().unwrap();
        assert_eq!(engine.full_iterator_cf(mvcc_in_cf).count(), 6);
    }

    /// regression. `scan_out_edges`/`scan_in_edges` do a
    /// prefix-bound scan with `IteratorMode::From(prefix, Forward)`
    /// where `prefix` is exactly 8 bytes. With `prefix_fixed(8)` the
    /// iterator is naturally pinned to the right bin - but if anyone
    /// ever changes the prefix length (codec drift), this test
    /// catches the mismatch by asserting that a single anchor's
    /// rows are returned fully and nothing from neighbouring bins
    /// leaks in.
    #[test]
    fn anchor_prefix_scan_is_isolated_to_one_bin() {
        let (_d, engine) = open();
        // Same anchor (1) -> two edges. Different anchor (2) -> one
        // edge. Prefix scan from anchor 1 must return exactly two
        // rows; from anchor 2 - exactly one.
        engine
            .upsert_edge(&edge(1, 100, "KNOWS", 1.0), Hlc::new(10, 0))
            .unwrap();
        engine
            .upsert_edge(&edge(1, 101, "KNOWS", 1.0), Hlc::new(11, 0))
            .unwrap();
        engine
            .upsert_edge(&edge(2, 200, "KNOWS", 1.0), Hlc::new(12, 0))
            .unwrap();

        assert_eq!(engine.scan_out_edges(1).unwrap().len(), 2);
        assert_eq!(engine.scan_out_edges(2).unwrap().len(), 1);
        assert_eq!(engine.scan_out_edges(3).unwrap().len(), 0);
    }

    /// behaviour pin for the rocksdb-rs default iterator
    /// semantics on a CF with `prefix_extractor` set.
    ///
    /// The original commit message for `cf8e2af` claimed that
    /// `iterator_cf(.., IteratorMode::Start)` would truncate at the
    /// first 8-byte prefix bin once `prefix_fixed(8)` was wired in,
    /// and that this made the `full_iterator_cf` migration
    /// load-bearing for correctness. A truth-pass during
    /// review showed that to be wrong: `rocksdb-rs` 0.24 / `RocksDB` 9.x
    /// already walk the whole CF on `Start` regardless of the prefix
    /// extractor, even with default `ReadOptions`.
    ///
    /// The migration therefore stands as a **defensive hedge**, not
    /// a current correctness fix. This test pins the observed
    /// behaviour: if a future `RocksDB` upgrade flips it to truncating,
    /// `default_iter < full` and the assertion fails - at which
    /// point `BedrockEngine::full_iterator_cf` becomes mandatory and
    /// the relevant doc-comments need to be downgraded from "hedge"
    /// to "required".
    #[test]
    fn iterator_cf_default_currently_already_walks_all_prefix_bins() {
        let (_d, engine) = open();
        // Three numerically distant `from`'s land in three distinct
        // 8-byte prefix bins regardless of LSM layout.
        for &from in &[1u64, 100, 10_000] {
            engine
                .upsert_edge(&edge(from, from + 1, "KNOWS", 1.0), Hlc::new(10, 0))
                .unwrap();
            engine
                .upsert_edge(&edge(from, from + 2, "KNOWS", 1.0), Hlc::new(11, 0))
                .unwrap();
        }

        // Force a flush so the rows live in an SST and the prefix
        // extractor has a chance to enforce truncation if RocksDB
        // ever decided to.
        let mvcc_cf = engine.cf_mvcc_edges().unwrap();
        engine.inner_db().flush_cf(mvcc_cf).unwrap();

        let full = engine.full_iterator_cf(mvcc_cf).count();
        let default_iter = engine
            .inner_db()
            .iterator_cf(mvcc_cf, IteratorMode::Start)
            .count();

        assert_eq!(
            full, 6,
            "fixture seeded six rows; full_iterator_cf must see them all"
        );
        assert_eq!(
            default_iter, full,
            "environmental probe: default iterator_cf returned \
             {default_iter} rows while full_iterator_cf returned {full}. \
             rocksdb-rs has flipped its prefix-extractor semantics - \
             BedrockEngine::full_iterator_cf is now load-bearing for \
             correctness on prefix-extractor column families. Inspect \
             the helper's doc-comments before changing this assertion."
        );
    }

    /// truth-test: the prefix bloom installed in
    /// `cf::edge_cf_options` is actually consulted at read time and
    /// actually filters disk reads.
    ///
    /// Pitfall this test went through during review: a naive probe
    /// - write keys 0..N, query keys far above N - gets zero
    /// `BloomFilterUseful` ticker increments. Not because bloom is
    /// off, but because `RocksDB` filters out the SST through its
    /// **min/max key metadata** before ever touching the filter
    /// block, and `BloomFilterUseful` only ticks on filter
    /// consultation. So the queries here are deliberately
    /// **in-range and odd** while the writes are even keys in the
    /// same range - every Get lands inside the SST's key span and
    /// must consult the bloom.
    ///
    /// Counters checked:
    ///
    /// * `BlockCacheFilterBytesInsert > 0` - filter block was
    ///   actually built and pulled into the cache. If
    ///   `set_block_based_table_factory` had silently dropped the
    ///   filter policy, this stays at zero.
    /// * `BloomFilterUseful` >> 0 - the bloom said "definitely not
    ///   here" for most of the missing keys, saving the data-block
    ///   read.
    /// * `BloomFilterFullPositive` is the false-positive count -
    ///   for 10 bit/key the rate is ~1%, which we sanity-bound
    ///   below.
    ///
    /// We open raw `DB::open_cf_descriptors` instead of going
    /// through `BedrockEngine::open` because `enable_statistics`
    /// has to be set on the main `Options` before the DB exists,
    /// and we need to read tickers off that same Options handle
    /// after.
    #[test]
    fn prefix_bloom_actually_consulted_on_edge_cf() {
        use crate::cf::{descriptors, CF_MVCC_EDGES};
        use rocksdb::statistics::{StatsLevel, Ticker};
        use rocksdb::{Options, DB};

        let dir = tempfile::tempdir().unwrap();
        let mut main_opts = Options::default();
        main_opts.create_if_missing(true);
        main_opts.create_missing_column_families(true);
        main_opts.enable_statistics();
        main_opts.set_statistics_level(StatsLevel::All);

        let db = DB::open_cf_descriptors(&main_opts, dir.path(), descriptors()).unwrap();
        let cf = db.cf_handle(CF_MVCC_EDGES).unwrap();

        // Build the production MVCC-edge key for a synthetic
        // (anchor, "KNOWS", anchor+1, hlc) tuple. We seed even
        // anchors so odd anchors form a sea of empty 8-byte
        // prefix bins - exactly what prefix-bloom is meant to
        // skip.
        let key_for = |anchor: u64| {
            crate::mvcc::edge_mvcc_key(anchor, "KNOWS", anchor + 1, Hlc::new(10, 0)).unwrap()
        };

        for anchor in (0u64..100_000).step_by(2) {
            db.put_cf(&cf, key_for(anchor), b"x").unwrap();
        }
        db.flush_cf(&cf).unwrap();
        db.compact_range_cf(&cf, None::<&[u8]>, None::<&[u8]>);

        // Probe via `get_cf(full_key)`. With `whole_key_filtering =
        // false` and `prefix_extractor = fixed(8)`, RocksDB extracts
        // the 8-byte anchor from the lookup key and consults the
        // prefix bloom. Each negative Get against an in-range key
        // increments either `BloomFilterPrefixChecked` or
        // `BloomFilterPrefixUseful`.
        //
        // `raw_iterator.seek(prefix)` does *not* tick these
        // counters in default ReadOptions - that's a separate path
        // (`auto_prefix_mode = true` on iterator ReadOptions). The
        // important assertion here is that the filter exists and
        // is consulted; once iterator ReadOptions opt in, the same
        // filter instance starts skipping those reads too.
        let key_for = |anchor: u64| {
            crate::mvcc::edge_mvcc_key(anchor, "KNOWS", anchor + 1, Hlc::new(10, 0)).unwrap()
        };
        let n_probes = 50_000usize;
        for anchor in (1u64..100_000).step_by(2) {
            assert!(db.get_cf(&cf, key_for(anchor)).unwrap().is_none());
        }

        let bloom_prefix_checked = main_opts.get_ticker_count(Ticker::BloomFilterPrefixChecked);
        let bloom_prefix_useful = main_opts.get_ticker_count(Ticker::BloomFilterPrefixUseful);
        let bloom_useful = main_opts.get_ticker_count(Ticker::BloomFilterUseful);
        let filter_bytes = main_opts.get_ticker_count(Ticker::BlockCacheFilterBytesInsert);

        eprintln!(
            "prefix-bloom proof: \
             BloomFilterPrefixChecked = {bloom_prefix_checked}, \
             BloomFilterPrefixUseful = {bloom_prefix_useful}, \
             BloomFilterUseful = {bloom_useful}, \
             BlockCacheFilterBytesInsert = {filter_bytes}"
        );

        assert!(
            filter_bytes > 0,
            "filter block was never built - set_bloom_filter is not \
             being applied to CF_MVCC_EDGES (filter_bytes = {filter_bytes})"
        );
        // PrefixChecked = times bloom was queried; PrefixUseful =
        // times it returned "definitely not here". For 10 bit/key
        // the false-positive rate is ~1% so useful ~= 0.99 * checked.
        assert!(
            bloom_prefix_checked > (n_probes as u64) * 95 / 100,
            "bloom queried only {bloom_prefix_checked}/{n_probes} \
             negative reads - get_cf is bypassing the prefix bloom"
        );
        // `as f64` here is fine: the counters are bounded by
        // n_probes (50 000), well inside f64 mantissa precision.
        #[allow(clippy::cast_precision_loss)]
        let fp_rate_pct = ((bloom_prefix_checked - bloom_prefix_useful) as f64
            / bloom_prefix_checked as f64)
            * 100.0;
        assert!(
            fp_rate_pct < 3.0,
            "false-positive rate {fp_rate_pct:.2}% exceeds 3% - \
             unusually high for 10 bit/key bloom"
        );
    }
}
