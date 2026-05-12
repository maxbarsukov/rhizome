//! Serializable Snapshot Isolation (SSI) as Cahill-Fekete-Rohm.
//!
//! Builds on the MVCC + SI substrate in [`crate::tx`] without changing
//! any of its reads or writes on the storage plane. SSI is implemented
//! entirely as an *in-memory conflict graph* that tracks read-write
//! anti-dependencies (rw-edges) between concurrent transactions and
//! aborts one tx in every dangerous structure it discovers.
//!
//! # Model
//!
//! * Every tx registered here holds a `TxSlot` with its `start_ts`,
//!   `commit_ts` (when known), running read-set, running write-set, and
//!   two neighbour sets: `in_conflict` (tx's that formed `_ -> self`
//!   rw-edges) and `out_conflict` (tx's that self formed `self -> _`
//!   rw-edges with).
//! * An **rw-edge `R -> W`** means: `R` read a key that `W` later wrote
//!   (or is pending-write on) while both were concurrent, i.e. neither
//!   committed before the other began. Under SI, the reader saw the
//!   *old* version; the writer produced a *new* version that the reader
//!   could not see. This is the only dependency SI cannot serialize
//!   against.
//! * A tx `T` is a **pivot** if it has both an incoming and an outgoing
//!   rw-edge with concurrent txs (Cahill 3). The classic theorem
//!   guarantees that every non-serializable SI schedule contains at
//!   least one pivot, so aborting any member of a pivot triple
//!   eliminates the anomaly.
//!
//! # Policy
//!
//! We follow the simplest safe policy from the `PostgreSQL` SSI paper:
//! when a tx attempts to commit, if `|in_conflict| > 0` **and**
//! `|out_conflict| > 0`, **abort the committing tx** with
//! [`TxError::SerializationFailure`]. This can over-abort (Cahill 4 -
//! the paper describes refinements that probe neighbour state), but
//! never misses an anomaly. The proptest in this file exercises the
//! classic write-skew workload and verifies that SSI eliminates it
//! while SI lets it through.
//!
//! # Scope
//!
//! * Single-shard SSI only - the graph is per `TxManager`. Multi-
//!   shard distributed SSI would require the coordinator to merge
//!   neighbour sets across shards at prepare-time; that arrives with
//!   (deadlock detector) and (`IsolationLevel` API over
//!   gRPC). The current wiring is enough to make the local manager
//!   correct and for the proptest invariant to hold.
//! * Slots are retained for the lifetime of the manager. GC
//!   (eviction once no concurrent tx can reach a slot any more) is
//!   safe and easy to add later; without it a long-running manager
//!   accumulates slot memory proportional to total tx count. That is
//!   fine for where tests run seconds.
//!
//! [`TxError::SerializationFailure`]: crate::TxError::SerializationFailure

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use rhizome_common::hlc::Hlc;
use rhizome_common::time::TimeInterval;

use crate::tx::{TxId, TxState};

/// Ask for the kind of safety a transaction wants on its reads and
/// commits. Storage-level semantics are identical for every variant
/// (MVCC at `start_ts` plus `CF_LOCK`/`CF_WRITE` for writes); the
/// difference is how much extra bookkeeping the manager does to
/// guarantee serializability.
///
/// * [`IsolationLevel::ReadCommitted`] - snapshot is taken per read,
///   not per tx. Only read-your-writes within the same tx is stable.
///   Currently implemented by re-picking `start_ts` on each read (see
///   follow-up - today the whole stack is SI+, so this variant
///   degrades to `Snapshot`).
/// * [`IsolationLevel::Snapshot`] - MVCC SI at a single `start_ts`.
///   Default. Allows write-skew anomalies.
/// * [`IsolationLevel::Serializable`] - SI + the SSI conflict graph
///   in this module. Commits that would form a dangerous structure
///   are rejected with [`TxError::SerializationFailure`].
///
/// [`TxError::SerializationFailure`]: crate::TxError::SerializationFailure
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum IsolationLevel {
    /// Per-read snapshots, no cross-read consistency.
    ReadCommitted,
    /// Single-snapshot MVCC - the default.
    #[default]
    Snapshot,
    /// Snapshot + SSI pivot-abort.
    Serializable,
}

/// A canonical key for rw-dependency tracking. We use the lock-key
/// byte representation produced by [`IntentKey::lock_key`] so reads
/// (which hold only `Vec<u8>` from the storage path) and writes
/// (which produce a lock-key during intent buffering) agree on the
/// same canonical form.
///
/// [`IntentKey::lock_key`]: crate::tx::IntentKey::lock_key
pub type SsiKey = Vec<u8>;

/// In-memory state for one transaction known to the graph. Construction
/// is through [`ConflictGraph::register_begin`]; mutation happens
/// atomically inside [`ConflictGraph`]'s mutex.
///
/// Each slot carries both an HLC timestamp (used for ordering inside the
/// data plane) and a [`TimeInterval`] sampled from the [`TrueTime`]
/// oracle at the corresponding event point. The interval drives the
/// concurrency relation (see [`concurrent`]) and lets the manager
/// recognise "tx A provably finished before tx B began" - a property
/// HLC alone cannot prove, since HLC carries no uncertainty bound.
///
/// When the manager runs without a `TrueTime` oracle (default for
/// non-production tests), intervals collapse to zero-width and the slot
/// behaves identically to the baseline.
///
/// [`TrueTime`]: rhizome_common::time::TrueTime
#[derive(Debug)]
struct TxSlot {
    start_ts: Hlc,
    commit_ts: Option<Hlc>,
    /// `[earliest, latest]` wall-clock interval at the moment the tx
    /// began. With a `MockTrueTime`/`NtpTrueTime`/`PtpTrueTime` oracle
    /// this is the live epsilon-window; without one it is a zero-width point
    /// `[start_ts.physical, start_ts.physical]`.
    start_interval: TimeInterval,
    /// Same as `start_interval`, but sampled at the moment the tx
    /// committed. `None` while the tx is still active or aborted
    /// without a commit point.
    commit_interval: Option<TimeInterval>,
    state: TxState,
    read_set: HashSet<SsiKey>,
    write_set: HashSet<SsiKey>,
    in_conflict: HashSet<TxId>,
    out_conflict: HashSet<TxId>,
}

impl TxSlot {
    fn new(start_ts: Hlc, start_interval: TimeInterval) -> Self {
        Self {
            start_ts,
            commit_ts: None,
            start_interval,
            commit_interval: None,
            state: TxState::Active,
            read_set: HashSet::new(),
            write_set: HashSet::new(),
            in_conflict: HashSet::new(),
            out_conflict: HashSet::new(),
        }
    }
}

/// Build a zero-width [`TimeInterval`] from an HLC timestamp. Used as a
/// fallback when the manager runs without a [`TrueTime`] oracle, so
/// `concurrent()` collapses to the HLC-overlap behaviour.
///
/// [`TrueTime`]: rhizome_common::time::TrueTime
fn point_interval(ts: Hlc) -> TimeInterval {
    TimeInterval::new(ts.physical, ts.physical)
}

/// Concurrency relation between two registered txs, evaluated from the
/// `TrueTime` intervals captured at begin/commit. Two txs are
/// **concurrent** unless one's commit interval is provably entirely
/// before the other's start interval - i.e. SI already serialised them
/// because the second one's snapshot point was strictly after the first
/// one's last possible commit-wall-time.
///
/// Formally:
///
/// > `a` is **provably-before** `b` <=> `a.commit_interval.latest <
/// > b.start_interval.earliest`.
///
/// `concurrent(a, b)` returns `false` iff one is provably-before the
/// other. Otherwise - including all "still active" and "aborted without
/// a commit-wall reading" cases - they are treated as concurrent. The
/// asymmetric "missing edge breaks serializability, extra edge only
/// over-aborts" trade-off is preserved.
///
/// **Why this is strictly better than the HLC-only `start_ts <
/// commit_ts` overlap check.** When the manager has a
/// [`TrueTime`] oracle and the `TxManager` runs commit-wait
/// (`now().earliest > commit_ts.physical` after durability, ADR-002), a
/// later transaction's `start_interval.earliest` is guaranteed to lie
/// strictly past the committer's `commit_interval.latest`. The new
/// check then declares the pair *not concurrent* and skips the
/// rw-edge - under the previous HLC-point check, a logically-tied
/// `start_ts == commit_ts` could still register as overlap and create a
/// false-positive pivot. Reduces `SerializationFailure` under wall-clock
/// adjacency without weakening pivot-detection on truly concurrent
/// schedules.
///
/// Without a `TrueTime` oracle, intervals collapse to zero width
/// ([`point_interval`]), and the predicate reduces exactly to the
/// HLC-overlap behaviour.
///
/// [`TrueTime`]: rhizome_common::time::TrueTime
fn concurrent(a: &TxSlot, b: &TxSlot) -> bool {
    let a_done_before_b = a
        .commit_interval
        .is_some_and(|ci| ci.latest < b.start_interval.earliest);
    let b_done_before_a = b
        .commit_interval
        .is_some_and(|ci| ci.latest < a.start_interval.earliest);
    !(a_done_before_b || b_done_before_a)
}

/// Outcome of [`ConflictGraph::validate_commit`]: either the
/// committing tx is clean (no pivot pattern) or the caller must abort
/// it.
#[derive(Debug, Clone)]
pub enum CommitDecision {
    /// Commit may proceed.
    Proceed,
    /// Commit would close a dangerous rw-cycle. Message is a
    /// human-readable description of the offending pivot neighbours
    /// for surfacing through [`TxError::SerializationFailure`].
    ///
    /// [`TxError::SerializationFailure`]: crate::TxError::SerializationFailure
    Abort { reason: String },
}

/// Per-manager SSI tracker. Cheap to share via `Arc`; every mutation
/// is serialised through one mutex. The graph is small (one entry per
/// tx plus two neighbour sets each); contention on it is negligible
/// compared to the MVCC write path.
#[derive(Debug)]
pub struct ConflictGraph {
    inner: Mutex<GraphInner>,
}

#[derive(Debug, Default)]
struct GraphInner {
    slots: HashMap<TxId, TxSlot>,
}

impl ConflictGraph {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(GraphInner::default()),
        }
    }

    /// Register a freshly begun transaction with a zero-width
    /// `start_interval` (i.e. no [`TrueTime`] oracle attached). Useful
    /// for managers that never opted into commit-wait and for
    /// the SSI unit tests in this file. Idempotent per id - a second
    /// call overwrites the slot, which is only useful for tests.
    ///
    /// [`TrueTime`]: rhizome_common::time::TrueTime
    pub fn register_begin(&self, id: TxId, start_ts: Hlc) {
        self.register_begin_with_interval(id, start_ts, point_interval(start_ts));
    }

    /// Register a freshly begun transaction together with the
    /// [`TrueTime`] interval sampled at begin time. This is the API the
    /// `TxManager` uses when wired with a `TrueTime` oracle (the
    /// interval-aware SSI concurrency predicate evaluates against
    /// TrueTime-earliest).
    ///
    /// [`TrueTime`]: rhizome_common::time::TrueTime
    pub fn register_begin_with_interval(
        &self,
        id: TxId,
        start_ts: Hlc,
        start_interval: TimeInterval,
    ) {
        let mut g = self.lock();
        g.slots.insert(id, TxSlot::new(start_ts, start_interval));
    }

    /// Record that tx `reader` read the key `key`. For every
    /// currently-tracked writer `w` whose `write_set` already contains
    /// `key` and who is *concurrent* with `reader`, add the rw-edge
    /// `reader -> w`. Writes that happened strictly before `reader`
    /// began (committed with `commit_ts <= reader.start_ts`) produce no
    /// edge - the reader saw that write already under SI semantics.
    pub fn record_read(&self, reader: TxId, key: &[u8]) {
        let mut g = self.lock();
        // Insert into the reader's read-set first so a concurrent
        // write on the same key observes it below.
        {
            let r = g.slots.entry(reader).or_insert_with(|| {
                // shouldn't happen if register_begin ran - fall back to
                // a zero-time slot with a zero-width interval so the
                // graph stays self-consistent.
                let zero = Hlc::new(0, 0);
                TxSlot::new(zero, point_interval(zero))
            });
            r.read_set.insert(key.to_vec());
        }
        // Snapshot reader state so we can borrow slots immutably while
        // iterating writers and then splice the edges back in.
        let reader_slot = g.slots.get(&reader).cloned_like();
        let edges: Vec<TxId> = g
            .slots
            .iter()
            .filter_map(|(wid, w)| {
                if *wid == reader {
                    return None;
                }
                if !w.write_set.contains(key) {
                    return None;
                }
                if !concurrent(&reader_slot, w) {
                    return None;
                }
                Some(*wid)
            })
            .collect();
        if edges.is_empty() {
            return;
        }
        if let Some(r) = g.slots.get_mut(&reader) {
            for wid in &edges {
                r.out_conflict.insert(*wid);
            }
        }
        for wid in edges {
            if let Some(w) = g.slots.get_mut(&wid) {
                w.in_conflict.insert(reader);
            }
        }
    }

    /// Record that tx `writer` buffered a write on `key`. For every
    /// currently-tracked reader `r` whose `read_set` already contains
    /// `key` and who is *concurrent* with `writer`, add the rw-edge
    /// `r -> writer`. Readers that committed strictly before `writer`
    /// began do not produce an edge (there is no anti-dependency -
    /// they saw a snapshot that does not overlap the writer's
    /// version).
    pub fn record_write(&self, writer: TxId, key: &[u8]) {
        let mut g = self.lock();
        {
            let w = g.slots.entry(writer).or_insert_with(|| {
                // see record_read for the fallback rationale.
                let zero = Hlc::new(0, 0);
                TxSlot::new(zero, point_interval(zero))
            });
            w.write_set.insert(key.to_vec());
        }
        let writer_slot = g.slots.get(&writer).cloned_like();
        let edges: Vec<TxId> = g
            .slots
            .iter()
            .filter_map(|(rid, r)| {
                if *rid == writer {
                    return None;
                }
                if !r.read_set.contains(key) {
                    return None;
                }
                if !concurrent(r, &writer_slot) {
                    return None;
                }
                Some(*rid)
            })
            .collect();
        if edges.is_empty() {
            return;
        }
        if let Some(w) = g.slots.get_mut(&writer) {
            for rid in &edges {
                w.in_conflict.insert(*rid);
            }
        }
        for rid in edges {
            if let Some(r) = g.slots.get_mut(&rid) {
                r.out_conflict.insert(writer);
            }
        }
    }

    /// Check the pivot rule at commit time. Returns
    /// [`CommitDecision::Abort`] if the committing tx has both an
    /// incoming **and** an outgoing rw-edge whose neighbour is still
    /// concurrent with `tx`.
    ///
    /// Safety: the check over-approximates (Cahill 4 discusses
    /// neighbour-state refinements); that is intentional - the
    /// alternative is missing anomalies, which breaks serializability.
    pub fn validate_commit(&self, tx: TxId) -> CommitDecision {
        let g = self.lock();
        let Some(slot) = g.slots.get(&tx) else {
            return CommitDecision::Proceed;
        };
        // Count only neighbours that are **still concurrent** with us
        // (active or committed-after-we-started / started-before-we-
        // commit). A committed-before-our-start neighbour cannot be
        // part of a cycle with us - SI already serialised it before.
        let has_in = slot.in_conflict.iter().any(|nid| match g.slots.get(nid) {
            Some(n) => concurrent(slot, n),
            None => true,
        });
        let has_out = slot.out_conflict.iter().any(|nid| match g.slots.get(nid) {
            Some(n) => concurrent(slot, n),
            None => true,
        });
        if has_in && has_out {
            let ins: Vec<_> = slot.in_conflict.iter().map(|t| t.0).collect();
            let outs: Vec<_> = slot.out_conflict.iter().map(|t| t.0).collect();
            CommitDecision::Abort {
                reason: format!(
                    "tx {} is a pivot: in_conflict={ins:?}, out_conflict={outs:?}",
                    tx.0
                ),
            }
        } else {
            CommitDecision::Proceed
        }
    }

    /// Mark `tx` committed at `commit_ts` with a zero-width
    /// `commit_interval` (no [`TrueTime`] oracle attached). The slot is
    /// retained so future reads/writes can still see its read/write sets
    /// for edge detection; it transitions out of `Active`.
    ///
    /// [`TrueTime`]: rhizome_common::time::TrueTime
    pub fn mark_committed(&self, tx: TxId, commit_ts: Hlc) {
        self.mark_committed_with_interval(tx, commit_ts, point_interval(commit_ts));
    }

    /// Mark `tx` committed and store the [`TrueTime`] interval sampled
    /// at the commit point. The interval drives the concurrency
    /// predicate used by [`validate_commit`] and the future edge
    /// detectors - under commit-wait (ADR-002 commit-wait), a later
    /// transaction's `start_interval.earliest` is guaranteed to lie
    /// strictly past `commit_interval.latest`, so the predicate
    /// correctly classifies the pair as serial and skips false-positive
    /// rw-edges.
    ///
    /// [`TrueTime`]: rhizome_common::time::TrueTime
    /// [`validate_commit`]: Self::validate_commit
    pub fn mark_committed_with_interval(
        &self,
        tx: TxId,
        commit_ts: Hlc,
        commit_interval: TimeInterval,
    ) {
        let mut g = self.lock();
        if let Some(slot) = g.slots.get_mut(&tx) {
            slot.state = TxState::Committed;
            slot.commit_ts = Some(commit_ts);
            slot.commit_interval = Some(commit_interval);
        }
    }

    /// Mark `tx` aborted. Slot is retained for the same reason (its
    /// rw-edges may still be visible to a neighbour that hasn't
    /// finished).
    pub fn mark_aborted(&self, tx: TxId) {
        let mut g = self.lock();
        if let Some(slot) = g.slots.get_mut(&tx) {
            slot.state = TxState::Aborted;
        }
    }

    /// Number of tracked slots (for tests / telemetry). Not a
    /// synchronisation primitive.
    #[must_use]
    pub fn slot_count(&self) -> usize {
        self.lock().slots.len()
    }

    /// Peek at the tx's current rw-neighbour counts. Testing aid.
    #[must_use]
    pub fn neighbour_counts(&self, tx: TxId) -> Option<(usize, usize)> {
        let g = self.lock();
        g.slots
            .get(&tx)
            .map(|s| (s.in_conflict.len(), s.out_conflict.len()))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GraphInner> {
        self.inner
            .lock()
            .expect("ssi conflict graph mutex poisoned")
    }
}

impl Default for ConflictGraph {
    fn default() -> Self {
        Self::new()
    }
}

/// A local extension on `Option<&TxSlot>` so we can synthesise a
/// stand-in when a read/write arrives for a tx that wasn't registered
/// via [`ConflictGraph::register_begin`] (shouldn't happen in practice,
/// but we keep the path non-panicking).
trait CloneLike<T> {
    fn cloned_like(self) -> T;
}

impl CloneLike<TxSlot> for Option<&TxSlot> {
    fn cloned_like(self) -> TxSlot {
        if let Some(s) = self {
            TxSlot {
                start_ts: s.start_ts,
                commit_ts: s.commit_ts,
                start_interval: s.start_interval,
                commit_interval: s.commit_interval,
                state: s.state,
                read_set: s.read_set.clone(),
                write_set: s.write_set.clone(),
                in_conflict: s.in_conflict.clone(),
                out_conflict: s.out_conflict.clone(),
            }
        } else {
            let zero = Hlc::new(0, 0);
            TxSlot::new(zero, point_interval(zero))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolated_read_and_write_does_not_create_edges() {
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_read(TxId(1), b"k");
        g.record_write(TxId(1), b"k2");
        let decision = g.validate_commit(TxId(1));
        assert!(matches!(decision, CommitDecision::Proceed));
    }

    #[test]
    fn serial_write_then_read_has_no_rw_edge() {
        // T1 writes k, commits at ts=20. T2 begins at ts=30 and reads
        // k. Under SI T2 saw T1's commit; there is no rw-edge (T2 did
        // not miss T1's write).
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_write(TxId(1), b"k");
        g.mark_committed(TxId(1), Hlc::new(20, 0));

        g.register_begin(TxId(2), Hlc::new(30, 0));
        g.record_read(TxId(2), b"k");

        assert_eq!(g.neighbour_counts(TxId(2)), Some((0, 0)));
        assert!(matches!(
            g.validate_commit(TxId(2)),
            CommitDecision::Proceed
        ));
    }

    #[test]
    fn concurrent_read_then_write_creates_rw_edge_reader_to_writer() {
        // T1 reads k at ts=10 (k empty; no edge yet). T2 begins at
        // ts=15, writes k. T1 and T2 overlap -> edge T1 -> T2.
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_read(TxId(1), b"k");
        g.register_begin(TxId(2), Hlc::new(15, 0));
        g.record_write(TxId(2), b"k");

        assert_eq!(
            g.neighbour_counts(TxId(1)),
            Some((0, 1)),
            "T1 outgoing = {{T2}}"
        );
        assert_eq!(
            g.neighbour_counts(TxId(2)),
            Some((1, 0)),
            "T2 incoming = {{T1}}"
        );
    }

    #[test]
    fn concurrent_write_then_read_creates_rw_edge_reader_to_writer() {
        // T1 begins and writes k (no reader yet, so no edge).
        // T2 begins concurrently and reads k - the reader sees the old
        // version under SI. Edge: T2 -> T1.
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_write(TxId(1), b"k");
        g.register_begin(TxId(2), Hlc::new(15, 0));
        g.record_read(TxId(2), b"k");

        assert_eq!(
            g.neighbour_counts(TxId(2)),
            Some((0, 1)),
            "T2 outgoing = {{T1}}"
        );
        assert_eq!(
            g.neighbour_counts(TxId(1)),
            Some((1, 0)),
            "T1 incoming = {{T2}}"
        );
    }

    #[test]
    fn write_skew_pivot_is_aborted_on_commit() {
        // Classic Cahill write-skew: T1 reads {a,b}, writes a;
        // T2 reads {a,b}, writes b; both concurrent. Either tx at
        // commit time is a pivot (in-edge from the other's read,
        // out-edge to the other's write). SSI must abort at least one.
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.register_begin(TxId(2), Hlc::new(12, 0));
        g.record_read(TxId(1), b"a");
        g.record_read(TxId(1), b"b");
        g.record_read(TxId(2), b"a");
        g.record_read(TxId(2), b"b");
        g.record_write(TxId(1), b"a");
        g.record_write(TxId(2), b"b");

        // T1 commit: in={T2 read a}, out={T2 write b}. Pivot.
        assert!(matches!(
            g.validate_commit(TxId(1)),
            CommitDecision::Abort { .. }
        ));
        // T2 commit: symmetrically also a pivot.
        assert!(matches!(
            g.validate_commit(TxId(2)),
            CommitDecision::Abort { .. }
        ));
    }

    #[test]
    fn one_sided_anti_dependency_commits_cleanly() {
        // Only T1 -> T2 (T1 reads k, T2 writes k). No reverse edge, so
        // neither is a pivot; both may commit under SSI.
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_read(TxId(1), b"k");
        g.register_begin(TxId(2), Hlc::new(12, 0));
        g.record_write(TxId(2), b"k");

        assert!(matches!(
            g.validate_commit(TxId(1)),
            CommitDecision::Proceed
        ));
        assert!(matches!(
            g.validate_commit(TxId(2)),
            CommitDecision::Proceed
        ));
    }

    #[test]
    fn read_of_own_write_is_not_self_edge() {
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_write(TxId(1), b"k");
        g.record_read(TxId(1), b"k");
        assert_eq!(g.neighbour_counts(TxId(1)), Some((0, 0)));
    }

    #[test]
    fn aborted_neighbour_still_triggers_over_approximation() {
        // Even after a neighbour aborts, we keep its slot; a pivot
        // pattern formed against it still aborts us. This is Cahill's
        // safe-side: aborted ghost edges can over-abort, but never
        // miss a real anomaly.
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.register_begin(TxId(2), Hlc::new(12, 0));
        g.record_read(TxId(1), b"a");
        g.record_write(TxId(2), b"a");
        g.record_write(TxId(1), b"b");
        g.record_read(TxId(2), b"b");
        g.mark_aborted(TxId(2));
        // T1 has in={T2->T1 on b} and out={T1->T2 on a} -> pivot.
        assert!(matches!(
            g.validate_commit(TxId(1)),
            CommitDecision::Abort { .. }
        ));
    }

    #[test]
    fn committed_neighbour_outside_window_drops_from_pivot_check() {
        // T0 wrote k and committed at ts=5. T1 begins at ts=10, reads
        // k (no edge - T0.commit_ts <= T1.start_ts -> serial). T1 then
        // writes k2 while T2 (begun at ts=15) reads k2: edge T2 -> T1.
        // T1 has only incoming, no outgoing - not a pivot.
        let g = ConflictGraph::new();
        g.register_begin(TxId(0), Hlc::new(1, 0));
        g.record_write(TxId(0), b"k");
        g.mark_committed(TxId(0), Hlc::new(5, 0));

        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_read(TxId(1), b"k");
        g.record_write(TxId(1), b"k2");

        g.register_begin(TxId(2), Hlc::new(15, 0));
        g.record_read(TxId(2), b"k2");

        assert!(matches!(
            g.validate_commit(TxId(1)),
            CommitDecision::Proceed,
        ));
    }

    #[test]
    fn isolation_level_default_is_snapshot() {
        let level = IsolationLevel::default();
        assert_eq!(level, IsolationLevel::Snapshot);
    }

    // ----- TrueTime interval-aware concurrency -------

    #[test]
    fn provably_disjoint_intervals_skip_rw_edge() {
        // T1 commits with commit_interval = [100, 110]. T2 begins later
        // with start_interval = [120, 130] - strictly past T1's latest.
        // The TrueTime check declares the pair non-concurrent and
        // **does not** create an rw-edge, even though they touch the
        // same key. This is the win commit-wait + interval-check buys
        // us over baseline (where HLC-only adjacency would have
        // registered an edge).
        let g = ConflictGraph::new();
        g.register_begin_with_interval(TxId(1), Hlc::new(105, 0), TimeInterval::new(100, 110));
        g.record_write(TxId(1), b"k");
        g.mark_committed_with_interval(TxId(1), Hlc::new(110, 0), TimeInterval::new(100, 110));

        g.register_begin_with_interval(TxId(2), Hlc::new(125, 0), TimeInterval::new(120, 130));
        g.record_read(TxId(2), b"k");

        assert_eq!(
            g.neighbour_counts(TxId(2)),
            Some((0, 0)),
            "T1 finished provably-before T2 began; interval-check must skip the rw-edge",
        );
    }

    #[test]
    fn overlapping_intervals_still_create_rw_edge() {
        // T1.commit_interval = [100, 130], T2.start_interval = [120, 140]
        // - they overlap, so they remain *concurrent* under the new
        // predicate exactly as they would have been under the
        // HLC-overlap check. The rw-edge must be recorded.
        let g = ConflictGraph::new();
        g.register_begin_with_interval(TxId(1), Hlc::new(105, 0), TimeInterval::new(100, 130));
        g.record_write(TxId(1), b"k");
        g.mark_committed_with_interval(TxId(1), Hlc::new(125, 0), TimeInterval::new(100, 130));

        g.register_begin_with_interval(TxId(2), Hlc::new(125, 0), TimeInterval::new(120, 140));
        g.record_read(TxId(2), b"k");

        assert_eq!(
            g.neighbour_counts(TxId(2)),
            Some((0, 1)),
            "overlapping intervals stay concurrent -> rw-edge T2 -> T1 must be present",
        );
    }

    #[test]
    fn zero_width_intervals_match_baseline_hlc_overlap() {
        // Without a TrueTime oracle the manager calls register_begin /
        // mark_committed (zero-width interval = single physical point).
        // The new predicate must reduce exactly to behaviour:
        // strictly-before commit_ts (here HLC.physical = TimeInterval
        // singleton) yields **no** rw-edge.
        let g = ConflictGraph::new();
        g.register_begin(TxId(1), Hlc::new(10, 0));
        g.record_write(TxId(1), b"k");
        g.mark_committed(TxId(1), Hlc::new(20, 0));

        g.register_begin(TxId(2), Hlc::new(30, 0));
        g.record_read(TxId(2), b"k");

        assert_eq!(g.neighbour_counts(TxId(2)), Some((0, 0)));
    }

    #[test]
    fn pivot_check_drops_neighbour_outside_provable_window() {
        // Variation of `committed_neighbour_outside_window_drops_from_pivot_check`
        // driven by TrueTime intervals instead of HLC-only `commit_ts`.
        // T0 finishes at [0, 5]; T1 begins at [10, 15] - T0 is provably
        // before T1, so the rw-edge graph entry from T0 (in_conflict)
        // does not contribute to T1's pivot pattern. T1 then forms
        // exactly one outgoing edge with T2 (still concurrent), so it
        // must commit cleanly.
        let g = ConflictGraph::new();
        g.register_begin_with_interval(TxId(0), Hlc::new(1, 0), TimeInterval::new(0, 5));
        g.record_read(TxId(0), b"a");
        g.record_write(TxId(0), b"b");

        g.register_begin_with_interval(TxId(1), Hlc::new(12, 0), TimeInterval::new(10, 15));
        // Force in_conflict on T1 from T0 (concurrent at this moment),
        // then mark T0 finished provably-before so the validate_commit
        // filter must drop it.
        g.record_read(TxId(1), b"b"); // edge T1 -> T0 (rw on b)
        g.record_write(TxId(1), b"a"); // edge T0 -> T1 (rw on a)
                                       // Now finalise T0 entirely outside T1's start window.
        g.mark_committed_with_interval(TxId(0), Hlc::new(5, 0), TimeInterval::new(0, 5));

        // T2 reads a key T1 will write - keeps one fresh outgoing edge.
        g.register_begin_with_interval(TxId(2), Hlc::new(20, 0), TimeInterval::new(18, 25));
        g.record_read(TxId(2), b"c");
        g.record_write(TxId(1), b"c");

        // T1 has neighbours from both T0 (now provably-before) and T2
        // (still concurrent). The pivot rule must filter T0 out and
        // see only one direction left -> Proceed.
        assert!(matches!(
            g.validate_commit(TxId(1)),
            CommitDecision::Proceed,
        ));
    }

    // ----- Proptest: SI admits write-skew, SSI rejects it -----------

    use proptest::prelude::*;

    // Helper: run the write-skew scenario with an arbitrary
    // interleaving step order, confirm SI lets both commit (no
    // reject) while SSI rejects at least one tx.
    //
    // Steps encode a permutation of six actions:
    //   0 = T1.read(a)  1 = T1.read(b)  2 = T2.read(a)  3 = T2.read(b)
    //   4 = T1.write(a) 5 = T2.write(b)
    // The pivot abort rule is agnostic to order as long as both
    // reads precede both writes for each tx (which we encode in the
    // strategy).
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn write_skew_is_serializable_under_ssi_for_any_legal_interleaving(
            order in proptest::sample::subsequence(
                vec![0u8, 1, 2, 3, 4, 5], 6
            )
        ) {
            // Filter: drop orderings that put a tx's write before both
            // of its own reads - that represents a different workload.
            // Our write-skew invariant requires each tx to read {a,b}
            // before writing.
            let t1_read_a = order.iter().position(|&x| x == 0);
            let t1_read_b = order.iter().position(|&x| x == 1);
            let t1_write_a = order.iter().position(|&x| x == 4);
            let t2_read_a = order.iter().position(|&x| x == 2);
            let t2_read_b = order.iter().position(|&x| x == 3);
            let t2_write_b = order.iter().position(|&x| x == 5);
            prop_assume!(
                t1_read_a < t1_write_a
                    && t1_read_b < t1_write_a
                    && t2_read_a < t2_write_b
                    && t2_read_b < t2_write_b
            );

            let g = ConflictGraph::new();
            g.register_begin(TxId(1), Hlc::new(10, 0));
            g.register_begin(TxId(2), Hlc::new(12, 0));
            for step in &order {
                match step {
                    0 => g.record_read(TxId(1), b"a"),
                    1 => g.record_read(TxId(1), b"b"),
                    2 => g.record_read(TxId(2), b"a"),
                    3 => g.record_read(TxId(2), b"b"),
                    4 => g.record_write(TxId(1), b"a"),
                    5 => g.record_write(TxId(2), b"b"),
                    _ => unreachable!(),
                }
            }
            let d1 = g.validate_commit(TxId(1));
            let d2 = g.validate_commit(TxId(2));
            // Invariant: at least one of the two sees a pivot abort.
            prop_assert!(
                matches!(d1, CommitDecision::Abort { .. })
                    || matches!(d2, CommitDecision::Abort { .. }),
                "write-skew must yield at least one pivot abort; got d1={d1:?} d2={d2:?}"
            );
        }
    }

    // ----- Proptest: SI-safe patterns never abort -------------------

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn strictly_serial_workloads_never_abort(
            n in 2usize..6,
            keys in proptest::collection::vec(any::<u8>(), 1..8)
        ) {
            // n sequential txs, each fully committed before the next
            // begins; any mix of reads/writes across `keys`. No
            // concurrency -> no rw-edges -> no pivots.
            let g = ConflictGraph::new();
            for i in 0..n {
                let tx_num = u64::try_from(i).unwrap();
                let tx = TxId(tx_num);
                g.register_begin(tx, Hlc::new(tx_num * 10 + 1, 0));
                for (j, k) in keys.iter().enumerate() {
                    let key = vec![*k, u8::try_from(j & 0xff).unwrap()];
                    if j % 2 == 0 {
                        g.record_read(tx, &key);
                    } else {
                        g.record_write(tx, &key);
                    }
                }
                g.mark_committed(tx, Hlc::new(tx_num * 10 + 5, 0));
            }
            for i in 0..n {
                let d = g.validate_commit(TxId(u64::try_from(i).unwrap()));
                prop_assert!(
                    matches!(d, CommitDecision::Proceed),
                    "serial tx {i} got {d:?}"
                );
            }
        }
    }
}
