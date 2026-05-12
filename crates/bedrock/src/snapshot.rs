//! `RocksDB` checkpoints - cheap, consistent snapshots for Raft.
//!
//! A checkpoint is a hard-linked copy of every live SST file plus a
//! fresh manifest. On the same filesystem it costs O(number of files)
//! metadata operations and zero bytes of data copy, which is exactly
//! the primitive the Raft snapshot transfer path wants.
//!
//! The destination directory must not yet exist - `create_checkpoint`
//! is the one that creates it. We expose a thin `create` helper so
//! the engine doesn't need to depend on `rocksdb::checkpoint` directly.

use std::path::Path;

use rocksdb::checkpoint::Checkpoint;
use rocksdb::DB;

use crate::error::Result;

pub(crate) fn create(db: &DB, path: impl AsRef<Path>) -> Result<()> {
    let cp = Checkpoint::new(db)?;
    cp.create_checkpoint(path)?;
    Ok(())
}
