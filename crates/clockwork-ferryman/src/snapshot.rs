//! Install-snapshot plumbing on top of `RocksDB` checkpoints.
//!
//! A raft snapshot for a shard is a consistent point-in-time image of
//! the shard's state machine (i.e. the `bedrock` column families for
//! that shard). The sender produces one via `BedrockEngine::create_checkpoint`
//! - a hard-linked copy of live SST files plus a fresh manifest -
//! then walks the resulting directory and emits each file as a
//! sequence of `SnapshotChunk`s over the `InstallSnapshot` RPC.
//!
//! The receiver stages chunks into a sibling directory keyed by
//! `relative_path`, preserving original file layout. Once `last` is
//! seen on every file, the staged directory is a valid `RocksDB`
//! database that can be opened directly or swapped into the live
//! engine. Ingestion into a running engine lands with the three-node
//! test (Commit 6) - this module's job is to get the bytes from one
//! node to another with integrity checks.
//!
//! Ordering contract per file (enforced by [`SnapshotReceiver`]):
//! - The first chunk for a given `relative_path` has `offset == 0`.
//! - Every subsequent chunk for the same path starts at exactly the
//!   previous `offset + data.len()` - no gaps, no overlaps.
//! - Exactly one chunk per file has `last == true`.
//!
//! Out-of-order or overlapping chunks are a protocol error and fail
//! the whole install. This keeps `write()` semantics append-only.

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use rhizome_proto::v1::SnapshotChunk;

use crate::error::{ClockworkError, Result};

/// Default chunk size for the snapshot streamer. 256 KiB balances
/// gRPC message framing overhead against memory pressure on the
/// receiver: a few KiB adds more messages per MiB of state; multi-MiB
/// chunks risk hitting tonic's default 4 MiB per-message limit once
/// proto overhead is added.
pub const DEFAULT_CHUNK_SIZE: usize = 256 * 1024;

/// Read a `RocksDB` checkpoint directory and chunk every file in it
/// into transport-ready `SnapshotChunk` messages.
///
/// Files are visited in `read_dir` order - not sorted - because the
/// receiver reconstructs them keyed by `relative_path` and does not
/// rely on global ordering. Each file is emitted fully before the
/// next begins so the receiver can checkpoint per-file offset state
/// cheaply.
///
/// A zero-byte file still produces exactly one chunk (offset 0, empty
/// data, `last = true`) so that the receiver can distinguish an empty
/// file from an absent one.
pub fn bundle_checkpoint_dir(
    checkpoint_dir: &Path,
    group_id: u64,
    snapshot_id: u64,
    chunk_size: usize,
) -> Result<Vec<SnapshotChunk>> {
    if chunk_size == 0 {
        return Err(ClockworkError::InvalidState(
            "snapshot chunk size must be > 0".into(),
        ));
    }

    let mut out = Vec::new();
    let mut files: Vec<PathBuf> = Vec::new();
    collect_files(checkpoint_dir, &mut files)?;

    for path in files {
        let relative_path = path
            .strip_prefix(checkpoint_dir)
            .map_err(|_| ClockworkError::InvalidState("path outside checkpoint root".into()))?
            .to_string_lossy()
            .into_owned();

        let mut file = fs::File::open(&path)?;
        let total = file.metadata()?.len();

        if total == 0 {
            out.push(SnapshotChunk {
                group_id,
                snapshot_id,
                offset: 0,
                data: Vec::new(),
                last: true,
                relative_path,
            });
            continue;
        }

        let mut offset: u64 = 0;
        let mut buf = vec![0u8; chunk_size];
        loop {
            let n = read_fully(&mut file, &mut buf)?;
            if n == 0 {
                break;
            }
            let end = offset + n as u64;
            let is_last = end == total;
            out.push(SnapshotChunk {
                group_id,
                snapshot_id,
                offset,
                data: buf[..n].to_vec(),
                last: is_last,
                relative_path: relative_path.clone(),
            });
            offset = end;
            if is_last {
                break;
            }
        }
    }

    Ok(out)
}

/// Fills `buf` as fully as possible in one syscall-retry loop, so
/// chunk sizes reflect the configured budget rather than whatever
/// `Read::read` happened to return on a partial read.
fn read_fully(reader: &mut impl Read, buf: &mut [u8]) -> Result<usize> {
    let mut written = 0;
    while written < buf.len() {
        let n = reader.read(&mut buf[written..])?;
        if n == 0 {
            break;
        }
        written += n;
    }
    Ok(written)
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let ft = entry.file_type()?;
        let p = entry.path();
        if ft.is_dir() {
            collect_files(&p, out)?;
        } else if ft.is_file() {
            out.push(p);
        }
        // Symlinks and other file types are ignored: a RocksDB
        // checkpoint is regular files only.
    }
    Ok(())
}

/// Receiving half of the snapshot protocol. Writes chunks into a
/// staging directory on disk, enforcing ordering invariants per file.
pub struct SnapshotReceiver {
    staging_dir: PathBuf,
    group_id: Option<u64>,
    snapshot_id: Option<u64>,
    /// Per-file cursor: the next expected offset and whether the file
    /// has been closed by a `last == true` chunk.
    files: HashMap<String, FileState>,
}

struct FileState {
    expected_offset: u64,
    finished: bool,
    handle: fs::File,
}

impl SnapshotReceiver {
    /// Open a new receiver rooted at `staging_dir`. The directory is
    /// created if absent and must be empty - a non-empty staging dir
    /// suggests a partial or concurrent install and is rejected.
    pub fn new(staging_dir: impl Into<PathBuf>) -> Result<Self> {
        let staging_dir = staging_dir.into();
        fs::create_dir_all(&staging_dir)?;
        if fs::read_dir(&staging_dir)?.next().is_some() {
            return Err(ClockworkError::InvalidState(format!(
                "staging dir {} is not empty",
                staging_dir.display()
            )));
        }
        Ok(Self {
            staging_dir,
            group_id: None,
            snapshot_id: None,
            files: HashMap::new(),
        })
    }

    /// Append one chunk. Returns an error if the chunk is out of
    /// order, or if the `(group_id, snapshot_id)` pair disagrees with
    /// the first chunk seen.
    pub fn write_chunk(&mut self, chunk: &SnapshotChunk) -> Result<()> {
        match self.group_id {
            None => self.group_id = Some(chunk.group_id),
            Some(g) if g != chunk.group_id => {
                return Err(ClockworkError::InvalidState(format!(
                    "snapshot group mismatch: expected {g}, got {}",
                    chunk.group_id
                )));
            }
            _ => {}
        }
        match self.snapshot_id {
            None => self.snapshot_id = Some(chunk.snapshot_id),
            Some(s) if s != chunk.snapshot_id => {
                return Err(ClockworkError::InvalidState(format!(
                    "snapshot id mismatch: expected {s}, got {}",
                    chunk.snapshot_id
                )));
            }
            _ => {}
        }

        if chunk.relative_path.is_empty() {
            return Err(ClockworkError::InvalidState(
                "snapshot chunk missing relative_path".into(),
            ));
        }
        // Defence against absolute paths or `..` components used to
        // escape the staging dir. Only normal, forward-only path
        // segments are accepted.
        let rel = Path::new(&chunk.relative_path);
        if rel.is_absolute()
            || rel.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::ParentDir | std::path::Component::RootDir
                )
            })
        {
            return Err(ClockworkError::InvalidState(format!(
                "unsafe snapshot path: {}",
                chunk.relative_path
            )));
        }

        let state = match self.files.entry(chunk.relative_path.clone()) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(v) => {
                if chunk.offset != 0 {
                    return Err(ClockworkError::InvalidState(format!(
                        "first chunk for {} has offset {}, expected 0",
                        chunk.relative_path, chunk.offset
                    )));
                }
                let full = self.staging_dir.join(&chunk.relative_path);
                if let Some(parent) = full.parent() {
                    fs::create_dir_all(parent)?;
                }
                let handle = fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&full)?;
                v.insert(FileState {
                    expected_offset: 0,
                    finished: false,
                    handle,
                })
            }
        };

        if state.finished {
            return Err(ClockworkError::InvalidState(format!(
                "chunk arrived for already-closed file {}",
                chunk.relative_path
            )));
        }
        if chunk.offset != state.expected_offset {
            return Err(ClockworkError::InvalidState(format!(
                "out-of-order chunk for {}: expected offset {}, got {}",
                chunk.relative_path, state.expected_offset, chunk.offset
            )));
        }

        state.handle.write_all(&chunk.data)?;
        state.expected_offset += chunk.data.len() as u64;
        if chunk.last {
            state.handle.flush()?;
            state.finished = true;
        }
        Ok(())
    }

    /// Finish the install and hand back the staging directory.
    /// Errors out if any file is still open (missing `last` marker).
    pub fn finalize(self) -> Result<PathBuf> {
        for (path, state) in &self.files {
            if !state.finished {
                return Err(ClockworkError::InvalidState(format!(
                    "snapshot file {path} never received last chunk"
                )));
            }
        }
        Ok(self.staging_dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, bytes: &[u8]) {
        fs::write(dir.join(name), bytes).unwrap();
    }

    #[test]
    fn bundle_and_receive_round_trip_reconstructs_files() {
        let src = tempfile::tempdir().unwrap();
        write(src.path(), "MANIFEST-000001", b"manifest bytes");
        write(src.path(), "CURRENT", b"MANIFEST-000001\n");
        // A payload that spans multiple chunks at chunk_size = 4.
        let big: Vec<u8> = (0u8..20).collect();
        write(src.path(), "000005.sst", &big);
        write(src.path(), "empty.log", b"");

        let chunks = bundle_checkpoint_dir(src.path(), 3, 77, 4).unwrap();
        assert!(
            chunks
                .iter()
                .any(|c| c.relative_path == "empty.log" && c.last && c.data.is_empty()),
            "empty files must produce a single last=true chunk",
        );

        let dst = tempfile::tempdir().unwrap();
        let dst_root = dst.path().join("recv");
        let mut recv = SnapshotReceiver::new(&dst_root).unwrap();
        for c in &chunks {
            recv.write_chunk(c).unwrap();
        }
        let staged = recv.finalize().unwrap();

        assert_eq!(
            fs::read(staged.join("MANIFEST-000001")).unwrap(),
            b"manifest bytes",
        );
        assert_eq!(
            fs::read(staged.join("CURRENT")).unwrap(),
            b"MANIFEST-000001\n"
        );
        assert_eq!(fs::read(staged.join("000005.sst")).unwrap(), big);
        assert_eq!(fs::read(staged.join("empty.log")).unwrap(), b"");
    }

    #[test]
    fn receiver_rejects_nonzero_first_offset() {
        let dst = tempfile::tempdir().unwrap();
        let mut recv = SnapshotReceiver::new(dst.path().join("recv")).unwrap();
        let err = recv
            .write_chunk(&SnapshotChunk {
                group_id: 1,
                snapshot_id: 1,
                offset: 4,
                data: vec![0; 4],
                last: true,
                relative_path: "a".into(),
            })
            .unwrap_err();
        assert!(matches!(err, ClockworkError::InvalidState(_)), "{err}");
    }

    #[test]
    fn receiver_rejects_gap_between_chunks() {
        let dst = tempfile::tempdir().unwrap();
        let mut recv = SnapshotReceiver::new(dst.path().join("recv")).unwrap();
        recv.write_chunk(&SnapshotChunk {
            group_id: 1,
            snapshot_id: 1,
            offset: 0,
            data: vec![1, 2],
            last: false,
            relative_path: "a".into(),
        })
        .unwrap();
        let err = recv
            .write_chunk(&SnapshotChunk {
                group_id: 1,
                snapshot_id: 1,
                offset: 4, // should be 2
                data: vec![3, 4],
                last: true,
                relative_path: "a".into(),
            })
            .unwrap_err();
        assert!(matches!(err, ClockworkError::InvalidState(_)), "{err}");
    }

    #[test]
    fn receiver_rejects_path_traversal() {
        let dst = tempfile::tempdir().unwrap();
        let mut recv = SnapshotReceiver::new(dst.path().join("recv")).unwrap();
        let err = recv
            .write_chunk(&SnapshotChunk {
                group_id: 1,
                snapshot_id: 1,
                offset: 0,
                data: vec![0; 4],
                last: true,
                relative_path: "../escape".into(),
            })
            .unwrap_err();
        assert!(matches!(err, ClockworkError::InvalidState(_)), "{err}");
    }

    #[test]
    fn finalize_errors_when_file_unclosed() {
        let dst = tempfile::tempdir().unwrap();
        let mut recv = SnapshotReceiver::new(dst.path().join("recv")).unwrap();
        recv.write_chunk(&SnapshotChunk {
            group_id: 1,
            snapshot_id: 1,
            offset: 0,
            data: vec![0; 4],
            last: false,
            relative_path: "a".into(),
        })
        .unwrap();
        let err = recv.finalize().unwrap_err();
        assert!(matches!(err, ClockworkError::InvalidState(_)), "{err}");
    }
}
