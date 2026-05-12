//! `GraphBatch`: an atomic group of graph mutations.
//!
//! Wraps `rocksdb::WriteBatch` with typed operations that know the
//! CF layout. Every edge put/delete writes to both `edges_out` and
//! `edges_in` in the same batch so the two indexes can never drift.
//! The batch is write-only by design; point reads should go through
//! `BedrockEngine`.

use rocksdb::WriteBatch;

use crate::engine::BedrockEngine;
use crate::error::Result;
use crate::lock::{decode_lock_key, LockMeta};
use crate::mvcc;
use crate::write_col::{write_key, WriteMeta};
use crate::{keys, value};
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::{Edge, Vertex};

pub struct GraphBatch {
    engine: BedrockEngine,
    inner: WriteBatch,
}

impl GraphBatch {
    pub(crate) fn new(engine: BedrockEngine) -> Self {
        Self {
            engine,
            inner: WriteBatch::default(),
        }
    }

    /// Upsert a vertex. The value is encoded immediately so later
    /// mutations to `v` don't leak into the batch.
    pub fn put_vertex(&mut self, v: &Vertex) -> Result<&mut Self> {
        let cf = self.engine.cf_vertices()?;
        self.inner
            .put_cf(cf, keys::vertex_key(v.id), value::encode_vertex(v));
        Ok(self)
    }

    /// Delete a vertex row. Edges are left untouched - see
    /// [`delete_vertex_cascade`](Self::delete_vertex_cascade) for the
    /// usual graph-safe variant.
    pub fn delete_vertex(&mut self, id: u64) -> Result<&mut Self> {
        let cf = self.engine.cf_vertices()?;
        self.inner.delete_cf(cf, keys::vertex_key(id));
        Ok(self)
    }

    /// Delete a vertex together with every edge that touches it.
    ///
    /// Snapshots the current out- and in-edge sets of `id`, queues a
    /// `delete_edge` for each (which removes both CF mirrors), then
    /// queues the vertex row itself. Everything lands in the same
    /// `WriteBatch`, so the cascade is atomic at commit time.
    ///
    /// Concurrent writers are not this batch's problem: cascades
    /// are driven from raft-serialised SM apply, so no new edges
    /// can appear between the scan and the apply. If a caller ever
    /// invokes this helper outside the SM apply path, they must
    /// serialise cascades externally.
    pub fn delete_vertex_cascade(&mut self, id: u64) -> Result<&mut Self> {
        for e in self.engine.scan_out_edges(id)? {
            self.delete_edge(e.from, &e.edge_type, e.to)?;
        }
        for e in self.engine.scan_in_edges(id)? {
            self.delete_edge(e.from, &e.edge_type, e.to)?;
        }
        self.delete_vertex(id)?;
        Ok(self)
    }

    /// Versioned counterpart of `delete_vertex_cascade`.
    /// Tombstones the vertex and every incident edge inside MVCC at
    /// `ts` so time-travel reads see the cascade collapse atomically.
    ///
    /// Intentional live read. The
    /// enumeration is identical to the hard-cascade path: this
    /// helper is invoked from raft-serialised SM apply, where there
    /// is no concurrent writer at this LSN, so live and
    /// `scan_out_edges_at(ts)` resolve to the same set. Live is
    /// cheaper and naturally deterministic across replicas.
    pub fn delete_vertex_versioned_cascade(&mut self, id: u64, ts: Hlc) -> Result<&mut Self> {
        for e in self.engine.scan_out_edges(id)? {
            self.delete_edge_versioned(e.from, &e.edge_type, e.to, ts)?;
        }
        for e in self.engine.scan_in_edges(id)? {
            self.delete_edge_versioned(e.from, &e.edge_type, e.to, ts)?;
        }
        self.delete_vertex_versioned(id, ts)?;
        Ok(self)
    }

    /// Upsert an edge. Writes to both `edges_out` and `edges_in` so
    /// incoming/outgoing scans stay consistent.
    pub fn put_edge(&mut self, e: &Edge) -> Result<&mut Self> {
        let out_cf = self.engine.cf_edges_out()?;
        let in_cf = self.engine.cf_edges_in()?;
        let out_key = keys::edge_out_key(e.from, &e.edge_type, e.to)?;
        let in_key = keys::edge_in_key(e.from, &e.edge_type, e.to)?;
        let val = value::encode_edge(e);
        self.inner.put_cf(out_cf, out_key, &val);
        self.inner.put_cf(in_cf, in_key, &val);
        Ok(self)
    }

    /// Delete an edge and its mirror.
    pub fn delete_edge(&mut self, from: u64, edge_type: &str, to: u64) -> Result<&mut Self> {
        let out_cf = self.engine.cf_edges_out()?;
        let in_cf = self.engine.cf_edges_in()?;
        self.inner
            .delete_cf(out_cf, keys::edge_out_key(from, edge_type, to)?);
        self.inner
            .delete_cf(in_cf, keys::edge_in_key(from, edge_type, to)?);
        Ok(self)
    }

    /// Upsert a vector tied to vertex `id` in `CF_VECTORS`.
    ///
    /// No dimensionality check here - the engine validates dimensions
    /// at query time against the whole column family. Callers who
    /// want per-row validation should own their own schema.
    pub fn put_vector(&mut self, id: u64, components: &[f32]) -> Result<&mut Self> {
        let cf = self.engine.cf_vectors()?;
        self.inner
            .put_cf(cf, keys::vertex_key(id), value::encode_vector(components));
        Ok(self)
    }

    /// Delete the vector row for `id` from `CF_VECTORS`.
    pub fn delete_vector(&mut self, id: u64) -> Result<&mut Self> {
        let cf = self.engine.cf_vectors()?;
        self.inner.delete_cf(cf, keys::vertex_key(id));
        Ok(self)
    }

    /// Upsert a vertex with an MVCC version at `ts` **and** refresh the
    /// live `CF_VERTICES` row in the same atomic batch. Readers taking
    /// a snapshot at `ts` or later see the new value; older snapshots
    /// keep resolving to earlier versions in `CF_MVCC_VERTICES`.
    pub fn put_vertex_versioned(&mut self, v: &Vertex, ts: Hlc) -> Result<&mut Self> {
        let live_cf = self.engine.cf_vertices()?;
        let mvcc_cf = self.engine.cf_mvcc_vertices()?;
        let encoded = value::encode_vertex(v);
        self.inner.put_cf(live_cf, keys::vertex_key(v.id), &encoded);
        self.inner.put_cf(
            mvcc_cf,
            mvcc::vertex_mvcc_key(v.id, ts),
            mvcc::encode_vertex_value(Some(v)),
        );
        Ok(self)
    }

    /// Tombstone a vertex in MVCC at `ts` and drop the live `CF_VERTICES`
    /// row. Edges are intentionally untouched - the caller decides
    /// whether cascade is a write-time or read-time concern (soft-delete
    /// policy lands in).
    pub fn delete_vertex_versioned(&mut self, id: u64, ts: Hlc) -> Result<&mut Self> {
        let live_cf = self.engine.cf_vertices()?;
        let mvcc_cf = self.engine.cf_mvcc_vertices()?;
        self.inner.delete_cf(live_cf, keys::vertex_key(id));
        self.inner.put_cf(
            mvcc_cf,
            mvcc::vertex_mvcc_key(id, ts),
            mvcc::encode_vertex_value(None),
        );
        Ok(self)
    }

    /// Upsert an edge into both directional indexes and append an MVCC
    /// version at `ts`. Snapshot reads of the same edge at earlier
    /// timestamps continue to resolve via `CF_MVCC_EDGES`.
    pub fn put_edge_versioned(&mut self, e: &Edge, ts: Hlc) -> Result<&mut Self> {
        let out_cf = self.engine.cf_edges_out()?;
        let in_cf = self.engine.cf_edges_in()?;
        let out_key = keys::edge_out_key(e.from, &e.edge_type, e.to)?;
        let in_key = keys::edge_in_key(e.from, &e.edge_type, e.to)?;
        let encoded = value::encode_edge(e);
        self.inner.put_cf(out_cf, out_key, &encoded);
        self.inner.put_cf(in_cf, in_key, &encoded);
        mvcc::put_versioned_edge_into_batch(&mut self.inner, &self.engine, e, ts)?;
        Ok(self)
    }

    /// Tombstone an edge in MVCC at `ts` and drop both directional live
    /// rows. Every version prior to `ts` remains available via
    /// `get_edge_as_of`.
    pub fn delete_edge_versioned(
        &mut self,
        from: u64,
        edge_type: &str,
        to: u64,
        ts: Hlc,
    ) -> Result<&mut Self> {
        let out_cf = self.engine.cf_edges_out()?;
        let in_cf = self.engine.cf_edges_in()?;
        self.inner
            .delete_cf(out_cf, keys::edge_out_key(from, edge_type, to)?);
        self.inner
            .delete_cf(in_cf, keys::edge_in_key(from, edge_type, to)?);
        mvcc::delete_versioned_edge_into_batch(
            &mut self.inner,
            &self.engine,
            from,
            edge_type,
            to,
            ts,
        )?;
        Ok(self)
    }

    /// Buffer a Percolator `CF_LOCK` put into the batch. `key` must be
    /// a valid `[kind:1][entity_identity]` lock key (see `lock.rs`).
    /// The 2PC coordinator uses this during the prepare phase to
    /// claim locks on every touched entity.
    pub fn buffer_lock_put(&mut self, key: &[u8], meta: &LockMeta) -> Result<&mut Self> {
        decode_lock_key(key)?;
        self.inner
            .put_cf(self.engine.cf_lock()?, key, meta.encode());
        Ok(self)
    }

    /// Buffer a Percolator `CF_LOCK` delete into the batch. Used on
    /// the commit and abort paths of 2PC to release the locks claimed
    /// during prepare. Idempotent - deleting a missing key is a no-op.
    pub fn buffer_lock_delete(&mut self, key: &[u8]) -> Result<&mut Self> {
        decode_lock_key(key)?;
        self.inner.delete_cf(self.engine.cf_lock()?, key);
        Ok(self)
    }

    /// Buffer a Percolator `CF_WRITE` commit record into the batch.
    /// `lock_key` is the entity's canonical lock key (with kind prefix);
    /// `commit_ts` is appended to form the `CF_WRITE` key. Writing the
    /// primary's record is the atomic decision point of a distributed
    /// commit - see `write_col.rs`.
    pub fn buffer_write_put(
        &mut self,
        lock_key: &[u8],
        commit_ts: Hlc,
        meta: WriteMeta,
    ) -> Result<&mut Self> {
        let key = write_key(lock_key, commit_ts)?;
        self.inner
            .put_cf(self.engine.cf_write()?, key, meta.encode());
        Ok(self)
    }

    pub(crate) fn into_inner(self) -> WriteBatch {
        self.inner
    }
}
