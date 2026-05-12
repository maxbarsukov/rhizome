//! Cursor pagination.
//!
//! Opaque base64-URL-safe cursor that pins a multi-page query to a
//! stable MVCC snapshot. The format is:
//!
//! ```text
//! [version:1][snap_hlc:12][kind:1][offset:8]   total = 22 bytes
//! ```
//!
//! `version = 0x01` (bumped on breaking changes), `snap_hlc` is the
//! [`Hlc`] of the transaction that started page 1, `kind in {0x01
//! Traversal, 0x02 Knn}`, `offset` counts items already yielded (not
//! page number - avoids coupling to `limit`).
//!
//! Encoded as `base64::URL_SAFE_NO_PAD` (~=30 chars) so cursors are
//! safe to stuff into URL query strings and JWT-like contexts without
//! percent-encoding.
//!
//! ## Snapshot discipline
//!
//! Page 1 callers open a transaction via [`TxManager::begin`] and pass
//! it into [`traverse_paginated`]; the cursor embeds
//! `tx.start_ts()`. For page 2+ callers must reopen the tx at that
//! snapshot via [`TxManager::begin_at`] - otherwise the server
//! rejects the cursor with [`PathError::InvalidQuery`]. Vectors are
//! not MVCC-versioned, so [`knn_paginated`] carries the snapshot for
//! correlation but does not enforce it against storage.
//!
//! ## Stability
//!
//! Both vertex and edge reads are snapshot-stable across pages:
//! edge enumeration goes through `mvcc::scan_*_edges_at` at the
//! cursor's snapshot Hlc. A concurrent writer committing new edges
//! between pages cannot shift BFS/DFS visit order.
//!
//! [`TxManager::begin`]: transaxxxtion::TxManager::begin
//! [`TxManager::begin_at`]: transaxxxtion::TxManager::begin_at

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use bedrock::{BedrockEngine, LockResolver, PrimaryProbe};
use rhizome_common::hlc::Hlc;
use rhizome_proto::v1::Vertex;
use tokio_util::sync::CancellationToken;
use transaxxxtion::Transaction;

use crate::error::{PathError, Result};
use crate::traversal::{traverse_cancellable, TraversalSpec};
use crate::vector::{knn_cancellable, KnnHit};

/// Current wire version. Bump on breaking format changes.
const CURSOR_VERSION: u8 = 0x01;
const KIND_TRAVERSAL: u8 = 0x01;
const KIND_KNN: u8 = 0x02;
const CURSOR_BYTES: usize = 1 + 12 + 1 + 8;

/// Opaque pagination cursor. Round-trips through
/// [`encode`][Self::encode] / [`decode`][Self::decode].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    version: u8,
    snapshot: Hlc,
    kind: CursorKind,
    offset: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CursorKind {
    Traversal,
    Knn,
}

impl Cursor {
    /// Build a traversal cursor for `offset` items already consumed.
    #[must_use]
    pub fn traversal(snapshot: Hlc, offset: u64) -> Self {
        Self {
            version: CURSOR_VERSION,
            snapshot,
            kind: CursorKind::Traversal,
            offset,
        }
    }

    /// Build a KNN cursor for `offset` hits already consumed.
    #[must_use]
    pub fn knn(snapshot: Hlc, offset: u64) -> Self {
        Self {
            version: CURSOR_VERSION,
            snapshot,
            kind: CursorKind::Knn,
            offset,
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> Hlc {
        self.snapshot
    }

    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Serialize to a base64-url-safe string (no padding).
    #[must_use]
    pub fn encode(&self) -> String {
        let mut buf = [0u8; CURSOR_BYTES];
        buf[0] = self.version;
        buf[1..13].copy_from_slice(&self.snapshot.encode());
        buf[13] = match self.kind {
            CursorKind::Traversal => KIND_TRAVERSAL,
            CursorKind::Knn => KIND_KNN,
        };
        buf[14..22].copy_from_slice(&self.offset.to_be_bytes());
        URL_SAFE_NO_PAD.encode(buf)
    }

    /// Parse an encoded cursor. Fails fast on length, version, or kind
    /// byte mismatch.
    pub fn decode(s: &str) -> Result<Self> {
        let bytes = URL_SAFE_NO_PAD
            .decode(s)
            .map_err(|e| PathError::InvalidQuery(format!("cursor base64: {e}")))?;
        if bytes.len() != CURSOR_BYTES {
            return Err(PathError::InvalidQuery(format!(
                "cursor length: expected {CURSOR_BYTES}, got {}",
                bytes.len()
            )));
        }
        let version = bytes[0];
        if version != CURSOR_VERSION {
            return Err(PathError::InvalidQuery(format!(
                "cursor version {version} not supported (expected {CURSOR_VERSION})"
            )));
        }
        let mut hlc_buf = [0u8; 12];
        hlc_buf.copy_from_slice(&bytes[1..13]);
        let snapshot = Hlc::decode(hlc_buf);
        let kind = match bytes[13] {
            KIND_TRAVERSAL => CursorKind::Traversal,
            KIND_KNN => CursorKind::Knn,
            other => {
                return Err(PathError::InvalidQuery(format!(
                    "cursor kind byte {other:#x} unknown"
                )));
            }
        };
        let mut off_buf = [0u8; 8];
        off_buf.copy_from_slice(&bytes[14..22]);
        let offset = u64::from_be_bytes(off_buf);
        Ok(Self {
            version,
            snapshot,
            kind,
            offset,
        })
    }

    fn expect_traversal(&self) -> Result<u64> {
        match self.kind {
            CursorKind::Traversal => Ok(self.offset),
            CursorKind::Knn => Err(PathError::InvalidQuery(
                "expected traversal cursor, got knn cursor".into(),
            )),
        }
    }

    fn expect_knn(&self) -> Result<u64> {
        match self.kind {
            CursorKind::Knn => Ok(self.offset),
            CursorKind::Traversal => Err(PathError::InvalidQuery(
                "expected knn cursor, got traversal cursor".into(),
            )),
        }
    }
}

/// Caller-supplied page request.
#[derive(Debug, Clone, Default)]
pub struct PageSpec {
    /// Max items to return. Zero -> `PathError::InvalidQuery`.
    pub limit: usize,
    /// None on page 1; carries snapshot + offset from page N-1.
    pub cursor: Option<Cursor>,
}

impl PageSpec {
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            cursor: None,
        }
    }

    #[must_use]
    pub fn with_cursor(mut self, cursor: Cursor) -> Self {
        self.cursor = Some(cursor);
        self
    }
}

/// One page of results.
#[derive(Debug, Clone, PartialEq)]
pub struct PaginatedResult<T> {
    pub items: Vec<T>,
    /// `None` when the next page would be empty - caller stops paging.
    pub next_cursor: Option<Cursor>,
}

/// Run `spec` and return one page. If `page.cursor` is `Some`, its
/// snapshot must equal `tx.start_ts()`; otherwise the function errors.
///
/// Complexity: the underlying `traverse` is executed in full each
/// page (it's capped by `max_depth` / gateway hard-caps anyway).
/// Batched / streaming pagination is a future extension.
pub fn traverse_paginated<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    spec: &TraversalSpec,
    page: &PageSpec,
) -> Result<PaginatedResult<Vertex>> {
    traverse_paginated_cancellable(
        tx,
        engine,
        resolver,
        now_ms,
        spec,
        page,
        &CancellationToken::new(),
    )
}

/// Cancellation-aware variant of [`traverse_paginated`]. Forwards
/// `cancel` into the underlying BFS/DFS - if fired mid-page the
/// call returns [`PathError::Cancelled`] and no partial page is
/// emitted.
pub fn traverse_paginated_cancellable<P: PrimaryProbe>(
    tx: &mut Transaction,
    engine: &BedrockEngine,
    resolver: &LockResolver<'_, P>,
    now_ms: u64,
    spec: &TraversalSpec,
    page: &PageSpec,
    cancel: &CancellationToken,
) -> Result<PaginatedResult<Vertex>> {
    let limit = validate_limit(page.limit)?;

    let (snapshot, offset) = match page.cursor {
        None => (tx.start_ts(), 0u64),
        Some(c) => {
            if c.snapshot != tx.start_ts() {
                return Err(PathError::InvalidQuery(format!(
                    "cursor snapshot {:?} does not match tx snapshot {:?} - reopen tx via TxManager::begin_at",
                    c.snapshot,
                    tx.start_ts()
                )));
            }
            (c.snapshot, c.expect_traversal()?)
        }
    };

    let all = traverse_cancellable(tx, engine, resolver, now_ms, spec, cancel)?;
    let offset_usize = offset_to_usize(offset)?;
    let items: Vec<Vertex> = all.iter().skip(offset_usize).take(limit).cloned().collect();
    let yielded = items.len();
    let new_offset = offset.saturating_add(yielded as u64);
    let next_cursor = if offset_usize + yielded < all.len() {
        Some(Cursor::traversal(snapshot, new_offset))
    } else {
        None
    };
    Ok(PaginatedResult { items, next_cursor })
}

/// Run a paginated KNN. `query` is the query vector; page 1 captures
/// the caller's snapshot as an informational tag (vectors live
/// outside MVCC, so there's no storage-side enforcement). The
/// underlying
/// `knn` is asked for `offset + limit + 1` hits so we can tell
/// whether a next page exists.
pub fn knn_paginated(
    engine: &BedrockEngine,
    query: &[f32],
    snapshot: Hlc,
    page: &PageSpec,
) -> Result<PaginatedResult<KnnHit>> {
    knn_paginated_cancellable(engine, query, snapshot, page, &CancellationToken::new())
}

/// Cancellation-aware variant of [`knn_paginated`]. See
/// [`knn_cancellable`] for the precise cancellation checkpoints.
pub fn knn_paginated_cancellable(
    engine: &BedrockEngine,
    query: &[f32],
    snapshot: Hlc,
    page: &PageSpec,
    cancel: &CancellationToken,
) -> Result<PaginatedResult<KnnHit>> {
    let limit = validate_limit(page.limit)?;
    let offset = match page.cursor {
        None => 0u64,
        Some(c) => {
            if c.snapshot != snapshot {
                return Err(PathError::InvalidQuery(format!(
                    "knn cursor snapshot {:?} does not match supplied snapshot {snapshot:?}",
                    c.snapshot
                )));
            }
            c.expect_knn()?
        }
    };

    let offset_usize = offset_to_usize(offset)?;
    let k = offset_usize
        .checked_add(limit)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| PathError::InvalidQuery("offset + limit overflows usize".into()))?;
    let hits = knn_cancellable(engine, query, k, cancel)?;
    let items: Vec<KnnHit> = hits
        .iter()
        .skip(offset_usize)
        .take(limit)
        .copied()
        .collect();
    let yielded = items.len();
    let has_more = offset_usize + yielded < hits.len();
    let next_cursor = if has_more {
        Some(Cursor::knn(snapshot, offset.saturating_add(yielded as u64)))
    } else {
        None
    };
    Ok(PaginatedResult { items, next_cursor })
}

fn validate_limit(limit: usize) -> Result<usize> {
    if limit == 0 {
        Err(PathError::InvalidQuery("limit must be > 0".into()))
    } else {
        Ok(limit)
    }
}

fn offset_to_usize(offset: u64) -> Result<usize> {
    usize::try_from(offset)
        .map_err(|_| PathError::InvalidQuery("cursor offset exceeds usize".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_roundtrip_traversal() {
        let c = Cursor::traversal(Hlc::new(1_234, 56), 42);
        let s = c.encode();
        let back = Cursor::decode(&s).unwrap();
        assert_eq!(back, c);
        assert_eq!(back.snapshot(), Hlc::new(1_234, 56));
        assert_eq!(back.offset(), 42);
    }

    #[test]
    fn cursor_roundtrip_knn() {
        let c = Cursor::knn(Hlc::new(u64::MAX - 1, u32::MAX), 0);
        let s = c.encode();
        let back = Cursor::decode(&s).unwrap();
        assert_eq!(back, c);
    }

    #[test]
    fn cursor_rejects_wrong_kind() {
        let t = Cursor::traversal(Hlc::new(1, 0), 5);
        let k = Cursor::knn(Hlc::new(1, 0), 5);
        assert!(t.expect_knn().is_err());
        assert!(k.expect_traversal().is_err());
    }

    #[test]
    fn cursor_rejects_bad_version() {
        let mut buf = [0u8; CURSOR_BYTES];
        buf[0] = 0x99;
        let s = URL_SAFE_NO_PAD.encode(buf);
        let err = Cursor::decode(&s).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("version")));
    }

    #[test]
    fn cursor_rejects_truncated_blob() {
        let s = URL_SAFE_NO_PAD.encode([CURSOR_VERSION, 0, 1, 2]);
        let err = Cursor::decode(&s).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("length")));
    }

    #[test]
    fn cursor_rejects_unknown_kind() {
        let mut buf = [0u8; CURSOR_BYTES];
        buf[0] = CURSOR_VERSION;
        buf[13] = 0x7F;
        let s = URL_SAFE_NO_PAD.encode(buf);
        let err = Cursor::decode(&s).unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("kind")));
    }

    #[test]
    fn cursor_rejects_garbage_base64() {
        let err = Cursor::decode("!!!not-base64!!!").unwrap_err();
        assert!(matches!(err, PathError::InvalidQuery(ref m) if m.contains("base64")));
    }

    #[test]
    fn page_spec_new_has_no_cursor() {
        let p = PageSpec::new(10);
        assert_eq!(p.limit, 10);
        assert!(p.cursor.is_none());
    }

    #[test]
    fn validate_limit_rejects_zero() {
        assert!(validate_limit(0).is_err());
        assert_eq!(validate_limit(1).unwrap(), 1);
    }
}
