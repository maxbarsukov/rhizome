//! Versioned schema layout - Git-like DAG in memory.
//!
//! # Layout contract
//!
//! The etcd keyspace managed by the Kotlin control plane is:
//!
//! ```text
//! /rhizome/schema/current                 -> {"version": <v>} pointer
//! /rhizome/schema/versions/<v>            -> SchemaDocument blob
//! /rhizome/schema/versions/<v>/parents    -> [<parent_v>, ...]
//! ```
//!
//! This module gives us a pure-Rust model of that DAG, used by tests
//! and by any node-side code that wants to introspect schema history
//! without pulling in jetcd. The control plane keeps etcd in sync
//! with whatever `VersionedStore` accepts.
//!
//! ## Invariants
//!
//! * Versions are strictly monotonic - attempting to insert version
//!   `v` after any version >= `v` exists is an error.
//! * Every parent listed in `parents` must already exist in the
//!   store. Unreachable parents are rejected at insert-time - we
//!   don't allow dangling references.
//! * `current` always points to an existing version, or `None` if
//!   the store is fresh.
//!
//! What we deliberately *don't* check: DAG acyclicity beyond
//! "parents < v" (monotonic versions give us a topological order for
//! free). Merge commits with multiple parents are allowed (future:
//! fast-forward vs merge policy lives on top of this layer, not in it).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::schema::SchemaDocument;

/// Monotonically-increasing schema tag. Newtype so we can't
/// accidentally swap it for an arbitrary `u64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaVersion(pub u64);

impl SchemaVersion {
    /// Convenience: the null version used before any doc is written.
    pub const ZERO: Self = Self(0);
}

impl std::fmt::Display for SchemaVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "v{}", self.0)
    }
}

/// One entry in the DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedEntry {
    /// The schema itself. Its `version` field matches the key.
    pub document: SchemaDocument,
    /// Versions that this one supersedes. Empty vec is the genesis
    /// case. Multiple parents model a merge - reserved for an online
    /// migration workflow but representable today.
    #[serde(default)]
    pub parents: Vec<SchemaVersion>,
}

/// Errors produced by [`VersionedStore`] operations.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum VersionedStoreError {
    /// Tried to insert a version whose number is not strictly greater
    /// than the highest already present.
    #[error("non-monotonic insert: version {attempted:?} is not greater than tip {tip:?}")]
    NotMonotonic {
        /// The version we tried to insert.
        attempted: SchemaVersion,
        /// The current tip.
        tip: SchemaVersion,
    },
    /// Tried to insert a version with a parent that's not in the store.
    #[error("parent {parent:?} does not exist in the store")]
    UnknownParent {
        /// The missing parent.
        parent: SchemaVersion,
    },
    /// Tried to set the pointer to a version that's not in the store.
    #[error("pointer target {target:?} does not exist")]
    UnknownTarget {
        /// The missing target.
        target: SchemaVersion,
    },
    /// The `document.version` inside the entry doesn't match the key
    /// the caller supplied at insert-time.
    #[error("entry.document.version ({doc:?}) disagrees with key ({key:?})")]
    VersionMismatch {
        /// Version field inside the document.
        doc: SchemaVersion,
        /// Version the caller addressed.
        key: SchemaVersion,
    },
}

/// Pure in-memory DAG of schema versions. Not thread-safe on its own -
/// wrap in `Arc<Mutex<_>>` / `Arc<RwLock<_>>` if you need concurrent
/// writers. Readers are cheap.
#[derive(Debug, Default, Clone)]
pub struct VersionedStore {
    entries: BTreeMap<SchemaVersion, VersionedEntry>,
    current: Option<SchemaVersion>,
}

impl VersionedStore {
    /// Fresh store with no versions and no pointer.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a new schema version.
    ///
    /// # Errors
    /// * `NotMonotonic` - the supplied version is <= any existing.
    /// * `UnknownParent` - one of the listed parents is missing.
    /// * `VersionMismatch` - `entry.document.version` disagrees with
    ///   `version`.
    ///
    /// Inserting does **not** move the `current` pointer; the caller
    /// picks when to switch. This matches the etcd-side contract where
    /// the control plane uploads version blobs eagerly and flips the
    /// pointer only once the migration script is satisfied.
    pub fn insert(
        &mut self,
        version: SchemaVersion,
        entry: VersionedEntry,
    ) -> Result<(), VersionedStoreError> {
        if entry.document.version != version.0 {
            return Err(VersionedStoreError::VersionMismatch {
                doc: SchemaVersion(entry.document.version),
                key: version,
            });
        }
        if let Some((&tip, _)) = self.entries.iter().next_back() {
            if version <= tip {
                return Err(VersionedStoreError::NotMonotonic {
                    attempted: version,
                    tip,
                });
            }
        }
        for parent in &entry.parents {
            if !self.entries.contains_key(parent) {
                return Err(VersionedStoreError::UnknownParent { parent: *parent });
            }
        }
        self.entries.insert(version, entry);
        Ok(())
    }

    /// Set the `current` pointer. Target must already be inserted.
    ///
    /// # Errors
    /// * `UnknownTarget` - the version isn't in the store.
    pub fn set_current(&mut self, target: SchemaVersion) -> Result<(), VersionedStoreError> {
        if !self.entries.contains_key(&target) {
            return Err(VersionedStoreError::UnknownTarget { target });
        }
        self.current = Some(target);
        Ok(())
    }

    /// The currently-pointed-at entry, if any.
    #[must_use]
    pub fn current(&self) -> Option<&VersionedEntry> {
        self.current.and_then(|v| self.entries.get(&v))
    }

    /// Version the pointer is currently at.
    #[must_use]
    pub const fn current_version(&self) -> Option<SchemaVersion> {
        self.current
    }

    /// Look up a specific version.
    #[must_use]
    pub fn get(&self, v: SchemaVersion) -> Option<&VersionedEntry> {
        self.entries.get(&v)
    }

    /// All versions, ascending.
    pub fn versions(&self) -> impl Iterator<Item = SchemaVersion> + '_ {
        self.entries.keys().copied()
    }

    /// Tip (highest) version - may differ from `current` because
    /// rollback flips the pointer backwards without removing entries.
    #[must_use]
    pub fn tip(&self) -> Option<SchemaVersion> {
        self.entries.keys().next_back().copied()
    }

    /// Roll the `current` pointer one step back along a chosen parent
    /// path. If the current entry has multiple parents you pick which
    /// one to walk to; pass `None` when the current has exactly one
    /// parent and you want the obvious choice.
    ///
    /// # Errors
    /// * `UnknownTarget` - pointer isn't set, or the chosen parent
    ///   isn't in the current's parent list.
    pub fn rollback_to_parent(
        &mut self,
        parent: Option<SchemaVersion>,
    ) -> Result<SchemaVersion, VersionedStoreError> {
        let current = self.current.ok_or(VersionedStoreError::UnknownTarget {
            target: SchemaVersion::ZERO,
        })?;
        let entry = self
            .entries
            .get(&current)
            .expect("invariant: current always exists in entries");
        let target = match parent {
            Some(p) if entry.parents.contains(&p) => p,
            None if entry.parents.len() == 1 => entry.parents[0],
            Some(p) => return Err(VersionedStoreError::UnknownTarget { target: p }),
            None => {
                return Err(VersionedStoreError::UnknownTarget {
                    target: SchemaVersion::ZERO,
                });
            }
        };
        self.current = Some(target);
        Ok(target)
    }

    /// Number of stored versions.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Is the store empty?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::SchemaDocument;

    fn doc_at(v: u64) -> SchemaDocument {
        let mut d = SchemaDocument::empty();
        d.version = v;
        d
    }

    fn entry(v: u64, parents: &[u64]) -> VersionedEntry {
        VersionedEntry {
            document: doc_at(v),
            parents: parents.iter().copied().map(SchemaVersion).collect(),
        }
    }

    #[test]
    fn genesis_insert_and_pointer() {
        let mut s = VersionedStore::new();
        s.insert(SchemaVersion(1), entry(1, &[])).unwrap();
        s.set_current(SchemaVersion(1)).unwrap();
        assert_eq!(s.current_version(), Some(SchemaVersion(1)));
    }

    #[test]
    fn monotonic_versions_only() {
        let mut s = VersionedStore::new();
        s.insert(SchemaVersion(3), entry(3, &[])).unwrap();
        let err = s.insert(SchemaVersion(2), entry(2, &[])).unwrap_err();
        assert_eq!(
            err,
            VersionedStoreError::NotMonotonic {
                attempted: SchemaVersion(2),
                tip: SchemaVersion(3),
            }
        );
    }

    #[test]
    fn parent_must_exist() {
        let mut s = VersionedStore::new();
        let err = s.insert(SchemaVersion(2), entry(2, &[1])).unwrap_err();
        assert_eq!(
            err,
            VersionedStoreError::UnknownParent {
                parent: SchemaVersion(1)
            }
        );
    }

    #[test]
    fn version_mismatch_rejected() {
        let mut s = VersionedStore::new();
        let e = VersionedEntry {
            document: doc_at(5),
            parents: vec![],
        };
        let err = s.insert(SchemaVersion(4), e).unwrap_err();
        assert_eq!(
            err,
            VersionedStoreError::VersionMismatch {
                doc: SchemaVersion(5),
                key: SchemaVersion(4),
            }
        );
    }

    #[test]
    fn rollback_walks_parent() {
        let mut s = VersionedStore::new();
        s.insert(SchemaVersion(1), entry(1, &[])).unwrap();
        s.insert(SchemaVersion(2), entry(2, &[1])).unwrap();
        s.insert(SchemaVersion(3), entry(3, &[2])).unwrap();
        s.set_current(SchemaVersion(3)).unwrap();

        let back = s.rollback_to_parent(None).unwrap();
        assert_eq!(back, SchemaVersion(2));
        assert_eq!(s.current_version(), Some(SchemaVersion(2)));
    }

    #[test]
    fn rollback_picks_named_parent_on_merge() {
        let mut s = VersionedStore::new();
        s.insert(SchemaVersion(1), entry(1, &[])).unwrap();
        s.insert(SchemaVersion(2), entry(2, &[1])).unwrap();
        s.insert(SchemaVersion(3), entry(3, &[1])).unwrap();
        // merge v4 from (v2, v3)
        s.insert(SchemaVersion(4), entry(4, &[2, 3])).unwrap();
        s.set_current(SchemaVersion(4)).unwrap();

        let err = s.rollback_to_parent(None).unwrap_err();
        assert!(matches!(err, VersionedStoreError::UnknownTarget { .. }));

        let back = s.rollback_to_parent(Some(SchemaVersion(3))).unwrap();
        assert_eq!(back, SchemaVersion(3));
    }

    #[test]
    fn tip_vs_current_differ_after_rollback() {
        let mut s = VersionedStore::new();
        s.insert(SchemaVersion(1), entry(1, &[])).unwrap();
        s.insert(SchemaVersion(2), entry(2, &[1])).unwrap();
        s.set_current(SchemaVersion(2)).unwrap();
        s.rollback_to_parent(None).unwrap();
        assert_eq!(s.tip(), Some(SchemaVersion(2)));
        assert_eq!(s.current_version(), Some(SchemaVersion(1)));
    }
}
