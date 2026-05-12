//! Byte-level key encoding.
//!
//! All integer fields are big-endian so that `RocksDB`'s lexicographic
//! ordering matches numeric ordering - critical for prefix scans
//! (e.g. "all outgoing edges of vertex X") and for Raft log replay
//! (entries sorted by index).
//!
//! The edge key shape `[from|to:8][et_len:2][et_bytes][to|from:8]`
//! is chosen so that:
//!   * `prefix = from` scans all outgoing edges of a vertex;
//!   * `prefix = from || et_len || et` scans only edges of one type;
//!   * the trailing `to` (or `from`) guarantees uniqueness even when
//!     the graph is a multigraph.
//!
//! Edge types are arbitrary UTF-8 strings but their byte length must
//! fit in `u16` (65535 bytes) - a limit we enforce on write.

use crate::error::BedrockError;

pub const VERTEX_KEY_LEN: usize = 8;
const U64_LEN: usize = 8;
const U16_LEN: usize = 2;
const U32_LEN: usize = 4;

/// Encode the key for a vertex row: 8-byte big-endian id.
#[must_use]
pub fn vertex_key(id: u64) -> [u8; VERTEX_KEY_LEN] {
    id.to_be_bytes()
}

/// Decode an 8-byte vertex key back to its id.
pub fn decode_vertex_key(bytes: &[u8]) -> crate::Result<u64> {
    let arr: [u8; U64_LEN] = bytes
        .try_into()
        .map_err(|_| BedrockError::InvalidKey("vertex key must be 8 bytes".into()))?;
    Ok(u64::from_be_bytes(arr))
}

/// Encode `[from][et_len][et][to]` - the `CF_EDGES_OUT` key.
pub fn edge_out_key(from: u64, edge_type: &str, to: u64) -> crate::Result<Vec<u8>> {
    encode_edge_key(from, edge_type, to)
}

/// Encode `[to][et_len][et][from]` - the `CF_EDGES_IN` key (mirror).
pub fn edge_in_key(from: u64, edge_type: &str, to: u64) -> crate::Result<Vec<u8>> {
    // Same layout, but the first u64 is the *other* endpoint so that
    // a prefix scan by `to` yields all incoming edges.
    encode_edge_key(to, edge_type, from)
}

/// Prefix for "all outgoing edges of `from`" regardless of type.
#[must_use]
pub fn edge_from_prefix(from: u64) -> [u8; U64_LEN] {
    from.to_be_bytes()
}

/// Prefix for "outgoing edges of `from` of type `edge_type`".
pub fn edge_from_type_prefix(from: u64, edge_type: &str) -> crate::Result<Vec<u8>> {
    let et_len = u16_len(edge_type)?;
    let mut out = Vec::with_capacity(U64_LEN + U16_LEN + edge_type.len());
    out.extend_from_slice(&from.to_be_bytes());
    out.extend_from_slice(&et_len.to_be_bytes());
    out.extend_from_slice(edge_type.as_bytes());
    Ok(out)
}

/// Decode an edge key `[a:8][et_len:2][et_bytes][b:8]` into `(a, et, b)`.
/// Interpretation of `a`/`b` depends on CF (out: from,to; in: to,from).
pub fn decode_edge_key(bytes: &[u8]) -> crate::Result<(u64, String, u64)> {
    if bytes.len() < U64_LEN + U16_LEN + U64_LEN {
        return Err(BedrockError::InvalidKey("edge key too short".into()));
    }
    let a = u64::from_be_bytes(bytes[0..U64_LEN].try_into().unwrap());
    let et_len = u16::from_be_bytes(bytes[U64_LEN..U64_LEN + U16_LEN].try_into().unwrap()) as usize;
    let et_start = U64_LEN + U16_LEN;
    let et_end = et_start + et_len;
    if bytes.len() != et_end + U64_LEN {
        return Err(BedrockError::InvalidKey(
            "edge key length disagrees with embedded et_len".into(),
        ));
    }
    let edge_type = std::str::from_utf8(&bytes[et_start..et_end])
        .map_err(|_| BedrockError::InvalidKey("edge type is not valid UTF-8".into()))?
        .to_owned();
    let b = u64::from_be_bytes(bytes[et_end..et_end + U64_LEN].try_into().unwrap());
    Ok((a, edge_type, b))
}

/// Encode a raft log key `[group_id:4][index:8]` big-endian.
#[must_use]
pub fn raft_log_key(group_id: u32, index: u64) -> [u8; U32_LEN + U64_LEN] {
    let mut out = [0u8; U32_LEN + U64_LEN];
    out[0..U32_LEN].copy_from_slice(&group_id.to_be_bytes());
    out[U32_LEN..].copy_from_slice(&index.to_be_bytes());
    out
}

fn encode_edge_key(a: u64, edge_type: &str, b: u64) -> crate::Result<Vec<u8>> {
    let et_len = u16_len(edge_type)?;
    let mut out = Vec::with_capacity(U64_LEN + U16_LEN + edge_type.len() + U64_LEN);
    out.extend_from_slice(&a.to_be_bytes());
    out.extend_from_slice(&et_len.to_be_bytes());
    out.extend_from_slice(edge_type.as_bytes());
    out.extend_from_slice(&b.to_be_bytes());
    Ok(out)
}

fn u16_len(s: &str) -> crate::Result<u16> {
    u16::try_from(s.len()).map_err(|_| {
        BedrockError::InvalidKey(format!("edge type too long ({} bytes, max 65535)", s.len()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vertex_key_is_be_and_sortable() {
        let a = vertex_key(1);
        let b = vertex_key(2);
        let c = vertex_key(256);
        assert!(a < b);
        assert!(b < c);
        assert_eq!(decode_vertex_key(&a).unwrap(), 1);
        assert_eq!(decode_vertex_key(&c).unwrap(), 256);
    }

    #[test]
    fn edge_out_key_roundtrip() {
        let k = edge_out_key(10, "FRIEND", 20).unwrap();
        let (from, et, to) = decode_edge_key(&k).unwrap();
        assert_eq!((from, et.as_str(), to), (10, "FRIEND", 20));
    }

    #[test]
    fn edge_in_key_swaps_endpoints() {
        let out = edge_out_key(10, "FRIEND", 20).unwrap();
        let inn = edge_in_key(10, "FRIEND", 20).unwrap();
        assert_ne!(out, inn);
        // edges_in is keyed by the incoming vertex, so the first 8 bytes are `to`.
        assert_eq!(&inn[0..8], &20u64.to_be_bytes());
    }

    #[test]
    fn prefix_scan_groups_outgoing_edges() {
        let p = edge_from_prefix(10);
        let k1 = edge_out_key(10, "A", 1).unwrap();
        let k2 = edge_out_key(10, "B", 99).unwrap();
        let k3 = edge_out_key(11, "A", 1).unwrap();
        assert!(k1.starts_with(&p));
        assert!(k2.starts_with(&p));
        assert!(!k3.starts_with(&p));
    }

    #[test]
    fn typed_prefix_distinguishes_edge_types() {
        let p_a = edge_from_type_prefix(10, "A").unwrap();
        let p_b = edge_from_type_prefix(10, "B").unwrap();
        let k_a = edge_out_key(10, "A", 1).unwrap();
        let k_b = edge_out_key(10, "B", 1).unwrap();
        assert!(k_a.starts_with(&p_a));
        assert!(!k_a.starts_with(&p_b));
        assert!(k_b.starts_with(&p_b));
        assert!(!k_b.starts_with(&p_a));
    }

    #[test]
    fn raft_log_key_sorts_by_group_then_index() {
        let a = raft_log_key(1, 10);
        let b = raft_log_key(1, 11);
        let c = raft_log_key(2, 0);
        assert!(a < b);
        assert!(b < c);
    }

    #[test]
    fn decode_rejects_short_keys() {
        assert!(decode_edge_key(&[0u8; 5]).is_err());
        assert!(decode_vertex_key(&[0u8; 7]).is_err());
    }

    #[test]
    fn decode_rejects_lying_et_len() {
        // Valid prefix + et_len=99 but missing bytes.
        let mut k = Vec::new();
        k.extend_from_slice(&1u64.to_be_bytes());
        k.extend_from_slice(&99u16.to_be_bytes());
        k.extend_from_slice(b"short");
        k.extend_from_slice(&2u64.to_be_bytes());
        assert!(decode_edge_key(&k).is_err());
    }
}
