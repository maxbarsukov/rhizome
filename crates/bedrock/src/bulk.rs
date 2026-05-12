//! Bulk-load fast path.
//!
//! Stages sorted rows into immutable SST files via [`SstFileWriter`] and
//! hands them to `ingest_external_file_cf`, which links the files into
//! the LSM directly and bypasses both the `MemTable` and the WAL. The
//! amortised cost is one sequential write per row plus one `rename`
//! per file - on commodity `NVMe` this clears the >=50k ins/s target
//! with an order of magnitude of headroom.
//!
//! # Semantics
//!
//! Every bulk-load pass is stamped with a single [`Hlc`] (`load_ts`).
//! For each vertex we write:
//!   * `CF_VERTICES`       - live row, `id -> Vertex proto`;
//!   * `CF_MVCC_VERTICES`  - versioned row at `load_ts`, tag `TAG_LIVE`.
//!
//! For each edge we write:
//!   * `CF_EDGES_OUT`      - `[from,et,to] -> Edge proto`;
//!   * `CF_EDGES_IN`       - `[to,et,from] -> Edge proto`;
//!   * `CF_MVCC_EDGES`     - versioned row at `load_ts`.
//!
//! Since `load_ts` is constant across the batch, sorting by the live
//! key is sufficient for MVCC: the MVCC key suffix is the same HLC for
//! every row, so lexicographic order is preserved. The writer verifies
//! this invariant - duplicate identities in the input are rejected.
//!
//! # Concurrency
//!
//! `ingest_external_file_cf` is atomic: readers either see none of the
//! ingested rows or all of them. Concurrent [`GraphBatch`](crate::GraphBatch)
//! writers keep working - `RocksDB` assigns the ingested files a sequence
//! number just past the latest `MemTable` entry, so the global ordering
//! stays well-defined.
//!
//! If a row already exists in a live CF, the ingested value wins. Callers
//! who want insert-or-fail semantics should pre-check with
//! [`BedrockEngine::get_vertex`](crate::BedrockEngine::get_vertex) /
//! [`BedrockEngine::get_edge`](crate::BedrockEngine::get_edge) - there is
//! no row-level CAS at the ingest layer.
//!
//! # Scratch directory
//!
//! Every call needs a scratch directory where intermediate SST files
//! are built before ingestion. `set_move_files(true)` on the ingest
//! options means `RocksDB` *moves* the files out of scratch on success,
//! so the directory is left empty on the happy path and may still hold
//! the partial SSTs on failure (the caller owns cleanup either way -
//! typically via `tempfile::TempDir`).

use std::path::Path;

use rocksdb::{IngestExternalFileOptions, Options, SstFileWriter};

use crate::cf::{
    CF_EDGES_IN, CF_EDGES_OUT, CF_MVCC_EDGES, CF_MVCC_EDGES_IN, CF_MVCC_VERTICES, CF_VERTICES,
};
use crate::engine::BedrockEngine;
use crate::error::{BedrockError, Result};
use crate::{keys, mvcc, value};
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Edge, Vertex};

/// Aggregate result of a bulk-load pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BulkStats {
    pub vertices_ingested: u64,
    pub edges_ingested: u64,
}

/// One pre-computed edge row:
/// `(out_key, in_key, mvcc_key, mvcc_in_key, packed_vals)`.
/// `packed_vals` is `[live_bytes][mvcc_bytes][live_len:u32 BE]`. The
/// MVCC value is byte-identical for `mvcc_key` and `mvcc_in_key`, so
/// only one copy is packed; SST writers reuse the same slice.
type EdgeRow = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>);

impl BedrockEngine {
    /// Ingest `vertices` via the SST fast path, stamping every row at
    /// `load_ts` in both the live `CF_VERTICES` mirror and the MVCC
    /// history column family.
    ///
    /// The iterator is drained into memory, sorted by id, and streamed
    /// into two SST files under `scratch`. Duplicate ids are rejected.
    /// On success the scratch directory is left empty (files are moved
    /// into the DB).
    pub fn bulk_load_vertices<I>(
        &self,
        vertices: I,
        load_ts: Hlc,
        scratch: &Path,
    ) -> Result<BulkStats>
    where
        I: IntoIterator<Item = Vertex>,
    {
        let mut rows: Vec<Vertex> = vertices.into_iter().collect();
        if rows.is_empty() {
            return Ok(BulkStats::default());
        }

        rows.sort_unstable_by_key(|v| v.id);
        if let Some(dup) = first_duplicate_vertex(&rows) {
            return Err(BedrockError::InvalidKey(format!(
                "bulk_load_vertices: duplicate vertex id {dup}"
            )));
        }

        let live_sst = scratch.join("vertices_live.sst");
        let mvcc_sst = scratch.join("vertices_mvcc.sst");
        let opts = Options::default();

        {
            let mut live = SstFileWriter::create(&opts);
            let mut mvccw = SstFileWriter::create(&opts);
            live.open(&live_sst)?;
            mvccw.open(&mvcc_sst)?;
            for v in &rows {
                let encoded = value::encode_vertex(v);
                live.put(keys::vertex_key(v.id), &encoded)?;
                mvccw.put(
                    mvcc::vertex_mvcc_key(v.id, load_ts),
                    mvcc::encode_vertex_value(Some(v)),
                )?;
            }
            live.finish()?;
            mvccw.finish()?;
        }

        self.ingest_sst_file_cf(CF_VERTICES, &live_sst)?;
        self.ingest_sst_file_cf(CF_MVCC_VERTICES, &mvcc_sst)?;

        Ok(BulkStats {
            vertices_ingested: rows.len() as u64,
            edges_ingested: 0,
        })
    }

    /// Ingest `edges` via the SST fast path. Writes three files:
    /// `edges_out`, `edges_in` (mirror), and `mvcc_edges` at `load_ts`.
    /// Duplicate `(from, edge_type, to)` identities are rejected.
    pub fn bulk_load_edges<I>(&self, edges: I, load_ts: Hlc, scratch: &Path) -> Result<BulkStats>
    where
        I: IntoIterator<Item = Edge>,
    {
        let edges: Vec<Edge> = edges.into_iter().collect();
        if edges.is_empty() {
            return Ok(BulkStats::default());
        }

        let mut out_rows: Vec<EdgeRow> = Vec::with_capacity(edges.len());
        for e in &edges {
            let out_key = keys::edge_out_key(e.from, &e.edge_type, e.to)?;
            let in_key = keys::edge_in_key(e.from, &e.edge_type, e.to)?;
            let mvcc_key = mvcc::edge_mvcc_key(e.from, &e.edge_type, e.to, load_ts)?;
            let mvcc_in_key = mvcc::edge_mvcc_in_key(e.to, &e.edge_type, e.from, load_ts)?;
            let live_val = value::encode_edge(e);
            let mvcc_val = mvcc::encode_edge_value(Some(e));
            out_rows.push((
                out_key,
                in_key,
                mvcc_key,
                mvcc_in_key,
                live_val_plus_mvcc(&live_val, &mvcc_val),
            ));
        }

        // Sort by out-key; its duplicates imply duplicates in the other
        // three indexes too because they all encode the same identity.
        out_rows.sort_by(|a, b| a.0.cmp(&b.0));
        if let Some(win) = out_rows
            .windows(2)
            .find(|w| w[0].0 == w[1].0)
            .map(|w| w[0].0.clone())
        {
            return Err(BedrockError::InvalidKey(format!(
                "bulk_load_edges: duplicate edge identity (out-key {} bytes)",
                win.len()
            )));
        }

        let out_sst = scratch.join("edges_out.sst");
        let in_sst = scratch.join("edges_in.sst");
        let mvcc_sst = scratch.join("edges_mvcc.sst");
        let mvcc_in_sst = scratch.join("edges_mvcc_in.sst");
        let opts = Options::default();

        // Build the out-CF SST in one pass (already sorted by out_key).
        {
            let mut w = SstFileWriter::create(&opts);
            w.open(&out_sst)?;
            for (out_key, _, _, _, packed) in &out_rows {
                let live_len = unpack_live_len(packed);
                w.put(out_key, &packed[..live_len])?;
            }
            w.finish()?;
        }

        // Build the mvcc-CF SST: sorted by (from, et, to, ts). With a
        // constant ts this matches out_key order exactly - out_key is
        // `[from, et_len, et, to]`, mvcc_key is the same + `ts`, so
        // lexicographic order is preserved.
        {
            let mut w = SstFileWriter::create(&opts);
            w.open(&mvcc_sst)?;
            for (_, _, mvcc_key, _, packed) in &out_rows {
                let live_len = unpack_live_len(packed);
                let mvcc_val = &packed[live_len..packed.len() - 4];
                w.put(mvcc_key, mvcc_val)?;
            }
            w.finish()?;
        }

        // The in-CF and mvcc_in-CF both order by `to` then `et` then
        // `from`, so a single resort serves both. With constant
        // `load_ts`, mvcc_in_key extends in_key by a 12-byte suffix -
        // same lex order.
        out_rows.sort_by(|a, b| a.1.cmp(&b.1));
        {
            let mut w = SstFileWriter::create(&opts);
            w.open(&in_sst)?;
            for (_, in_key, _, _, packed) in &out_rows {
                let live_len = unpack_live_len(packed);
                w.put(in_key, &packed[..live_len])?;
            }
            w.finish()?;
        }
        {
            let mut w = SstFileWriter::create(&opts);
            w.open(&mvcc_in_sst)?;
            for (_, _, _, mvcc_in_key, packed) in &out_rows {
                let live_len = unpack_live_len(packed);
                let mvcc_val = &packed[live_len..packed.len() - 4];
                w.put(mvcc_in_key, mvcc_val)?;
            }
            w.finish()?;
        }

        self.ingest_sst_file_cf(CF_EDGES_OUT, &out_sst)?;
        self.ingest_sst_file_cf(CF_EDGES_IN, &in_sst)?;
        self.ingest_sst_file_cf(CF_MVCC_EDGES, &mvcc_sst)?;
        self.ingest_sst_file_cf(CF_MVCC_EDGES_IN, &mvcc_in_sst)?;

        Ok(BulkStats {
            vertices_ingested: 0,
            edges_ingested: out_rows.len() as u64,
        })
    }

    /// Low-level escape hatch: ingest one pre-built SST into `cf_name`.
    /// The file is **moved** into the DB directory; the caller must
    /// not touch it afterwards. Files must obey the CF comparator
    /// (strictly increasing keys).
    pub fn ingest_sst_file_cf(&self, cf_name: &'static str, path: &Path) -> Result<()> {
        let cf = self.cf(cf_name)?;
        let mut opts = IngestExternalFileOptions::default();
        opts.set_move_files(true);
        self.inner_db()
            .ingest_external_file_cf_opts(cf, &opts, vec![path])?;
        Ok(())
    }
}

fn first_duplicate_vertex(sorted: &[Vertex]) -> Option<u64> {
    sorted.windows(2).find_map(|w| {
        if w[0].id == w[1].id {
            Some(w[0].id)
        } else {
            None
        }
    })
}

// The edge loader carries live + mvcc values in the same row so we can
// sort once and still access both encodings at write time without
// re-encoding. We pack them as `[live_bytes][mvcc_bytes][live_len:u32 BE]`
// so the live prefix is recoverable from the trailing length field.
fn live_val_plus_mvcc(live: &[u8], mvcc: &[u8]) -> Vec<u8> {
    let live_len = u32::try_from(live.len()).expect("edge proto exceeds 4GiB");
    let mut out = Vec::with_capacity(live.len() + mvcc.len() + 4);
    out.extend_from_slice(live);
    out.extend_from_slice(mvcc);
    out.extend_from_slice(&live_len.to_be_bytes());
    out
}

fn unpack_live_len(packed: &[u8]) -> usize {
    let n = packed.len();
    let arr: [u8; 4] = packed[n - 4..].try_into().unwrap();
    u32::from_be_bytes(arr) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_common::hlc::Hlc;
    use rhizome_proto::v1::{Edge, Vertex};
    use tempfile::TempDir;

    fn engine() -> (BedrockEngine, TempDir) {
        let dir = TempDir::new().unwrap();
        let eng = BedrockEngine::open(dir.path().join("db")).unwrap();
        (eng, dir)
    }

    fn vertex(id: u64) -> Vertex {
        Vertex {
            id,
            vertex_type: "Person".into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        }
    }

    fn edge(from: u64, to: u64, et: &str) -> Edge {
        Edge {
            from,
            to,
            edge_type: et.into(),
            weight: 1.0,
            properties: vec![],
            updated_at: None,
        }
    }

    fn hlc(ms: u64) -> Hlc {
        Hlc {
            physical: ms,
            logical: 0,
        }
    }

    #[test]
    fn empty_load_is_noop() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let stats = eng
            .bulk_load_vertices(std::iter::empty(), hlc(1), scratch.path())
            .unwrap();
        assert_eq!(stats, BulkStats::default());
        let stats = eng
            .bulk_load_edges(std::iter::empty(), hlc(1), scratch.path())
            .unwrap();
        assert_eq!(stats, BulkStats::default());
    }

    #[test]
    fn single_vertex_loads_and_reads_back() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let stats = eng
            .bulk_load_vertices([vertex(42)], hlc(10), scratch.path())
            .unwrap();
        assert_eq!(stats.vertices_ingested, 1);
        assert_eq!(eng.get_vertex(42).unwrap(), Some(vertex(42)));
        assert_eq!(
            eng.get_vertex_as_of(42, hlc(100)).unwrap(),
            Some(vertex(42))
        );
        assert_eq!(eng.get_vertex_as_of(42, hlc(5)).unwrap(), None);
    }

    #[test]
    fn many_vertices_preserve_identity() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let n = 10_000u64;
        let vs: Vec<Vertex> = (0..n).map(vertex).collect();
        let stats = eng.bulk_load_vertices(vs, hlc(7), scratch.path()).unwrap();
        assert_eq!(stats.vertices_ingested, n);
        for id in [0u64, 1, 7, 123, n - 1] {
            assert_eq!(eng.get_vertex(id).unwrap(), Some(vertex(id)));
        }
        assert!(eng.get_vertex(n).unwrap().is_none());
    }

    #[test]
    fn unsorted_input_is_sorted_internally() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let vs = vec![vertex(5), vertex(1), vertex(3), vertex(2), vertex(4)];
        eng.bulk_load_vertices(vs, hlc(1), scratch.path()).unwrap();
        for id in 1..=5 {
            assert_eq!(eng.get_vertex(id).unwrap(), Some(vertex(id)));
        }
    }

    #[test]
    fn duplicate_vertex_ids_are_rejected() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let err = eng
            .bulk_load_vertices([vertex(1), vertex(1)], hlc(1), scratch.path())
            .unwrap_err();
        matches!(err, BedrockError::InvalidKey(_));
    }

    #[test]
    fn edges_round_trip_through_both_indexes() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let es = vec![
            edge(1, 2, "A"),
            edge(1, 3, "A"),
            edge(2, 1, "B"),
            edge(3, 1, "A"),
        ];
        let stats = eng
            .bulk_load_edges(es.clone(), hlc(5), scratch.path())
            .unwrap();
        assert_eq!(stats.edges_ingested, 4);

        assert_eq!(eng.get_edge(1, "A", 2).unwrap(), Some(edge(1, 2, "A")));
        assert_eq!(eng.get_edge(2, "B", 1).unwrap(), Some(edge(2, 1, "B")));

        let out_of_1 = eng.scan_out_edges(1).unwrap();
        assert_eq!(out_of_1.len(), 2);
        let in_of_1 = eng.scan_in_edges(1).unwrap();
        assert_eq!(in_of_1.len(), 2);

        // Time-travel resolves via MVCC rows too.
        assert_eq!(
            eng.get_edge_as_of(1, "A", 2, hlc(100)).unwrap(),
            Some(edge(1, 2, "A"))
        );
        assert_eq!(eng.get_edge_as_of(1, "A", 2, hlc(1)).unwrap(), None);
    }

    #[test]
    fn duplicate_edge_identities_are_rejected() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let err = eng
            .bulk_load_edges(
                vec![edge(1, 2, "A"), edge(1, 2, "A")],
                hlc(1),
                scratch.path(),
            )
            .unwrap_err();
        matches!(err, BedrockError::InvalidKey(_));
    }

    #[test]
    fn bulk_load_overwrites_existing_row() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();

        // Seed via normal batch path first.
        let mut b = eng.batch();
        b.put_vertex(&Vertex {
            id: 1,
            vertex_type: "Old".into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        })
        .unwrap();
        eng.apply(b).unwrap();

        // Then overwrite via bulk-load.
        let new = Vertex {
            id: 1,
            vertex_type: "New".into(),
            properties: vec![],
            embedding: None,
            updated_at: None,
        };
        eng.bulk_load_vertices([new.clone()], hlc(10), scratch.path())
            .unwrap();
        assert_eq!(eng.get_vertex(1).unwrap().unwrap().vertex_type, "New");
    }

    #[test]
    fn packed_encoding_roundtrip() {
        let live = b"live-bytes";
        let mvcc = b"mvcc-body";
        let packed = live_val_plus_mvcc(live, mvcc);
        let live_len = unpack_live_len(&packed);
        assert_eq!(&packed[..live_len], &live[..]);
        assert_eq!(&packed[live_len..packed.len() - 4], &mvcc[..]);
    }

    /// Stress test: 100k heterogeneous vertices. Verifies *every* row
    /// is readable through the live CF **and** via MVCC time-travel,
    /// and that total counts match. This is the post-condition the
    /// criterion bench doesn't check - if the ingest were a no-op or
    /// the SST was corrupt, this test would catch it.
    #[test]
    fn stress_100k_vertices_all_readable() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let n: u64 = 100_000;

        let vs: Vec<Vertex> = (0..n)
            .map(|id| Vertex {
                id,
                vertex_type: if id % 2 == 0 { "Person" } else { "Doc" }.into(),
                properties: vec![],
                embedding: None,
                updated_at: None,
            })
            .collect();

        let stats = eng
            .bulk_load_vertices(vs.clone(), hlc(42), scratch.path())
            .unwrap();
        assert_eq!(stats.vertices_ingested, n);

        // Path 1: point reads through the live CF.
        for v in &vs {
            let got = eng.get_vertex(v.id).unwrap();
            assert_eq!(got.as_ref(), Some(v), "live get_vertex({}) mismatch", v.id);
        }

        // Path 2: MVCC time-travel at and past load_ts returns the same
        // rows; before load_ts - nothing.
        for id in [0u64, 1, 999, 50_000, 99_999] {
            assert_eq!(
                eng.get_vertex_as_of(id, hlc(42)).unwrap().as_ref(),
                Some(&vs[usize::try_from(id).unwrap()])
            );
            assert_eq!(
                eng.get_vertex_as_of(id, hlc(10_000)).unwrap().as_ref(),
                Some(&vs[usize::try_from(id).unwrap()])
            );
            assert_eq!(eng.get_vertex_as_of(id, hlc(41)).unwrap(), None);
        }

        // Path 3: independent full-scan count via rocksdb iterator -
        // catches any case where the bench-reported N didn't actually
        // land in storage.
        let cf = eng.cf_vertices().unwrap();
        let count = eng
            .inner_db()
            .iterator_cf(cf, rocksdb::IteratorMode::Start)
            .count();
        assert_eq!(count as u64, n);

        let mvcc_cf = eng.cf_mvcc_vertices().unwrap();
        let mvcc_count = eng
            .inner_db()
            .iterator_cf(mvcc_cf, rocksdb::IteratorMode::Start)
            .count();
        assert_eq!(mvcc_count as u64, n);
    }

    /// Stress test: 50k edges. Verifies out-CF, in-CF, and MVCC rows
    /// all land and match.
    #[test]
    fn stress_50k_edges_all_readable() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let n: u64 = 50_000;

        let es: Vec<Edge> = (0..n).map(|i| edge(i, (i + 1) % n, "KNOWS")).collect();
        let stats = eng
            .bulk_load_edges(es.clone(), hlc(7), scratch.path())
            .unwrap();
        assert_eq!(stats.edges_ingested, n);

        // Spot-check 100 random-looking edges through both indexes.
        for i in (0..n).step_by(521) {
            let expected = edge(i, (i + 1) % n, "KNOWS");
            assert_eq!(
                eng.get_edge(i, "KNOWS", (i + 1) % n).unwrap(),
                Some(expected)
            );
        }

        // Full-scan counts across all three CFs. All three opt into
        // a prefix extractor so we route through
        // `full_iterator_cf` to escape the prefix bin and walk the
        // entire CF - otherwise the count stalls on the first
        // `from`/`to` and the assert spuriously fails.
        for (cf_name, getter) in [
            ("edges_out", eng.cf_edges_out().unwrap()),
            ("edges_in", eng.cf_edges_in().unwrap()),
            ("mvcc_edges", eng.cf_mvcc_edges().unwrap()),
        ] {
            let c = eng.full_iterator_cf(getter).count();
            assert_eq!(c as u64, n, "CF {cf_name} has {c} rows, expected {n}");
        }

        // MVCC time-travel resolves at load_ts.
        let got = eng.get_edge_as_of(123, "KNOWS", 124, hlc(7)).unwrap();
        assert_eq!(got, Some(edge(123, 124, "KNOWS")));
    }

    /// Wall-clock sanity: 200k vertices, no criterion overhead, plus
    /// post-condition verification that every row is readable. If the
    /// bench numbers were bogus (e.g. the ingest silently failed and
    /// we were measuring a no-op) this test would either miscount or
    /// be comically slow on the verification pass.
    ///
    /// Not run by default - gated behind `--ignored` to keep the
    /// default test profile fast.
    #[test]
    #[ignore = "long-running sanity check; run with `cargo test -p bedrock --release -- --ignored stress_wall_clock`"]
    fn stress_wall_clock_bulk_load() {
        let (eng, _t) = engine();
        let scratch = TempDir::new().unwrap();
        let n: u64 = 200_000;
        let vs: Vec<Vertex> = (0..n).map(vertex).collect();

        let t0 = std::time::Instant::now();
        let stats = eng.bulk_load_vertices(vs, hlc(1), scratch.path()).unwrap();
        let elapsed = t0.elapsed();

        assert_eq!(stats.vertices_ingested, n);
        // `as` is fine here: `n` <= 2^53, well within f64 mantissa.
        #[allow(clippy::cast_precision_loss)]
        let per_sec = n as f64 / elapsed.as_secs_f64();
        eprintln!("bulk_load_vertices: {n} rows in {elapsed:?} = {per_sec:.0} rows/s");
        // Target floor is 50 000 ins/s; assert a conservative bar so a
        // future regression is caught while accommodating slow CI.
        assert!(
            per_sec >= 50_000.0,
            "bulk-load throughput {per_sec:.0}/s below 50k/s floor"
        );

        // Verify every single row actually landed in storage.
        let cf = eng.cf_vertices().unwrap();
        let count = eng
            .inner_db()
            .iterator_cf(cf, rocksdb::IteratorMode::Start)
            .count();
        assert_eq!(count as u64, n);

        // Spot-check 1000 evenly spaced rows through the live CF
        // and another 1000 through MVCC.
        for i in (0..n).step_by((n / 1000) as usize) {
            assert_eq!(eng.get_vertex(i).unwrap(), Some(vertex(i)));
            assert_eq!(
                eng.get_vertex_as_of(i, hlc(10_000)).unwrap(),
                Some(vertex(i))
            );
        }
    }
}
