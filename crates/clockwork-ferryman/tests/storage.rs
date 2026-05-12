//! End-to-end tests for the `raft::Storage` bedrock adapter.
//!
//! These exercise append/compact/snapshot semantics against real
//! `RocksDB` in a tempdir - mocking would hide exactly the issues we
//! care about (key encoding, reverse scans, truncation races).

use bedrock::BedrockEngine;
use clockwork_ferryman::BedrockRaftStorage;
use raft::eraftpb::{ConfState, Entry, EntryType, HardState, Snapshot, SnapshotMetadata};
use raft::{GetEntriesContext, Storage};
use tempfile::TempDir;

fn engine() -> (BedrockEngine, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (BedrockEngine::open(dir.path()).unwrap(), dir)
}

fn entry(index: u64, term: u64) -> Entry {
    let mut e = Entry::new();
    e.set_index(index);
    e.set_term(term);
    e.set_entry_type(EntryType::EntryNormal);
    e.set_data(format!("e@{index}-t{term}").into_bytes().into());
    e
}

#[test]
fn empty_log_defaults_match_raft_spec() {
    let (e, _d) = engine();
    let s = BedrockRaftStorage::new(e, 0);

    // No prior state: first_index=1, last_index=0 (truncated.index).
    assert_eq!(s.first_index().unwrap(), 1);
    assert_eq!(s.last_index().unwrap(), 0);

    let st = s.initial_state().unwrap();
    assert_eq!(st.hard_state, HardState::default());
    assert_eq!(st.conf_state, ConfState::default());

    // term(0) is truncated.term = 0.
    assert_eq!(s.term(0).unwrap(), 0);
}

#[test]
fn append_and_read_entries() {
    let (e, _d) = engine();
    let s = BedrockRaftStorage::new(e, 0);

    let es = vec![entry(1, 1), entry(2, 1), entry(3, 2)];
    s.append(&es).unwrap();

    assert_eq!(s.first_index().unwrap(), 1);
    assert_eq!(s.last_index().unwrap(), 3);
    assert_eq!(s.term(2).unwrap(), 1);
    assert_eq!(s.term(3).unwrap(), 2);

    let got = s
        .entries(1, 4, None, GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len(), 3);
    assert_eq!(got[0].index, 1);
    assert_eq!(got[2].term, 2);
}

#[test]
fn entries_honours_max_size_but_always_returns_one() {
    let (e, _d) = engine();
    let s = BedrockRaftStorage::new(e, 0);
    s.append(&[entry(1, 1), entry(2, 1), entry(3, 1)]).unwrap();

    // max_size smaller than a single entry still yields the first.
    let got = s
        .entries(1, 4, Some(1u64), GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len(), 1);

    // max_size = u64::MAX returns all.
    let got = s
        .entries(1, 4, u64::MAX, GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len(), 3);
}

#[test]
fn append_truncates_conflicting_tail() {
    let (e, _d) = engine();
    let s = BedrockRaftStorage::new(e, 0);
    s.append(&[entry(1, 1), entry(2, 1), entry(3, 1)]).unwrap();

    // Leader overwrites from index 2 with new term.
    s.append(&[entry(2, 2), entry(3, 2), entry(4, 2)]).unwrap();

    assert_eq!(s.last_index().unwrap(), 4);
    assert_eq!(s.term(2).unwrap(), 2);
    assert_eq!(s.term(4).unwrap(), 2);
}

#[test]
fn hard_state_and_conf_state_round_trip() {
    let (e, _d) = engine();
    let s = BedrockRaftStorage::new(e, 0);

    let mut hs = HardState::new();
    hs.set_term(7);
    hs.set_vote(3);
    hs.set_commit(5);
    s.set_hard_state(&hs).unwrap();

    let mut cs = ConfState::new();
    cs.set_voters(vec![1, 2, 3]);
    s.set_conf_state(&cs).unwrap();

    let st = s.initial_state().unwrap();
    assert_eq!(st.hard_state, hs);
    assert_eq!(st.conf_state, cs);
}

#[test]
fn compact_advances_first_index_and_preserves_term() {
    let (e, _d) = engine();
    let s = BedrockRaftStorage::new(e, 0);
    s.append(&[entry(1, 1), entry(2, 1), entry(3, 2), entry(4, 2)])
        .unwrap();

    s.compact(2).unwrap();

    assert_eq!(s.first_index().unwrap(), 3);
    assert_eq!(s.term(2).unwrap(), 1);
    assert!(matches!(
        s.term(1).unwrap_err(),
        raft::Error::Store(raft::StorageError::Compacted)
    ));
    assert!(matches!(
        s.entries(1, 5, None, GetEntriesContext::empty(false))
            .unwrap_err(),
        raft::Error::Store(raft::StorageError::Compacted)
    ));

    let got = s
        .entries(3, 5, None, GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len(), 2);
}

#[test]
fn apply_snapshot_clears_covered_log() {
    let (e, _d) = engine();
    let s = BedrockRaftStorage::new(e, 0);
    s.append(&[entry(1, 1), entry(2, 1), entry(3, 1)]).unwrap();

    let mut meta = SnapshotMetadata::new();
    meta.set_index(3);
    meta.set_term(1);
    let mut cs = ConfState::new();
    cs.set_voters(vec![1, 2, 3]);
    meta.set_conf_state(cs.clone());

    let mut snap = Snapshot::new();
    snap.set_metadata(meta);
    snap.set_data(b"state-machine-bytes".to_vec().into());

    s.apply_snapshot(&snap).unwrap();

    assert_eq!(s.first_index().unwrap(), 4);
    assert_eq!(s.last_index().unwrap(), 3);
    assert_eq!(s.term(3).unwrap(), 1);
    assert_eq!(s.initial_state().unwrap().conf_state, cs);

    let got = s.snapshot(0, 0).unwrap();
    assert_eq!(got.get_metadata().get_index(), 3);
    assert_eq!(got.get_data(), b"state-machine-bytes");

    // Requesting a newer snapshot than we have -> temporarily unavailable.
    assert!(matches!(
        s.snapshot(10, 0).unwrap_err(),
        raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable)
    ));
}

#[test]
fn groups_are_isolated_on_shared_engine() {
    let (e, _d) = engine();
    let a = BedrockRaftStorage::new(e.clone(), 1);
    let b = BedrockRaftStorage::new(e, 2);

    a.append(&[entry(1, 1), entry(2, 1)]).unwrap();
    b.append(&[entry(1, 5)]).unwrap();

    assert_eq!(a.last_index().unwrap(), 2);
    assert_eq!(a.term(2).unwrap(), 1);

    assert_eq!(b.last_index().unwrap(), 1);
    assert_eq!(b.term(1).unwrap(), 5);

    // Compacting one group must not disturb the other.
    a.compact(2).unwrap();
    assert_eq!(a.first_index().unwrap(), 3);
    assert_eq!(b.first_index().unwrap(), 1);
    assert_eq!(b.term(1).unwrap(), 5);
}

#[test]
fn state_persists_across_engine_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = BedrockEngine::open(dir.path()).unwrap();
        let s = BedrockRaftStorage::new(e, 0);
        s.append(&[entry(1, 1), entry(2, 1)]).unwrap();
        let mut hs = HardState::new();
        hs.set_term(4);
        hs.set_vote(1);
        s.set_hard_state(&hs).unwrap();
    }
    let e = BedrockEngine::open(dir.path()).unwrap();
    let s = BedrockRaftStorage::new(e, 0);
    assert_eq!(s.last_index().unwrap(), 2);
    assert_eq!(s.initial_state().unwrap().hard_state.get_term(), 4);
}
