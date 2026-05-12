//! Value codec for `RocksDB` row values.
//!
//! We store wire-level `Vertex`/`Edge` protos directly. This means
//! the on-disk representation is the same as the gRPC representation,
//! so reads can forward bytes to the network layer without a decode
//! if a query doesn't need to inspect fields.

use prost::Message;
use rhizome_proto::v1::{Edge, Vertex};

use crate::error::Result;

#[must_use]
pub fn encode_vertex(v: &Vertex) -> Vec<u8> {
    v.encode_to_vec()
}

pub fn decode_vertex(bytes: &[u8]) -> Result<Vertex> {
    Vertex::decode(bytes).map_err(Into::into)
}

#[must_use]
pub fn encode_edge(e: &Edge) -> Vec<u8> {
    e.encode_to_vec()
}

pub fn decode_edge(bytes: &[u8]) -> Result<Edge> {
    Edge::decode(bytes).map_err(Into::into)
}

/// Pack a vector as little-endian f32s. No header - callers know the
/// row belongs to `CF_VECTORS` so every 4 bytes is one component.
#[must_use]
pub fn encode_vector(v: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(v.len() * 4);
    for f in v {
        out.extend_from_slice(&f.to_le_bytes());
    }
    out
}

pub fn decode_vector(bytes: &[u8]) -> Result<Vec<f32>> {
    if bytes.len() % 4 != 0 {
        return Err(crate::error::BedrockError::InvalidValue(format!(
            "vector byte length {} is not a multiple of 4",
            bytes.len()
        )));
    }
    Ok(bytes
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rhizome_proto::v1::{property_value, Hlc, Property, PropertyValue, VectorValue};

    #[test]
    fn vertex_roundtrip() {
        let v = Vertex {
            id: 7,
            vertex_type: "Person".into(),
            properties: vec![Property {
                name: "age".into(),
                value: Some(PropertyValue {
                    value: Some(property_value::Value::IntVal(30)),
                }),
            }],
            embedding: Some(VectorValue {
                components: vec![0.0, 1.0],
            }),
            updated_at: Some(Hlc {
                physical: 42,
                logical: 1,
            }),
        };
        let bytes = encode_vertex(&v);
        assert_eq!(decode_vertex(&bytes).unwrap(), v);
    }

    #[test]
    fn vector_roundtrip_and_le_layout() {
        let v = vec![0.0_f32, 1.5, -2.25, f32::from_bits(0x3f80_0000)];
        let bytes = encode_vector(&v);
        assert_eq!(bytes.len(), v.len() * 4);
        // First f32 is 0.0 -> all zero bytes.
        assert_eq!(&bytes[0..4], &[0, 0, 0, 0]);
        let back = decode_vector(&bytes).unwrap();
        assert_eq!(back, v);
    }

    #[test]
    fn vector_decode_rejects_misaligned_bytes() {
        assert!(decode_vector(&[0, 0, 0]).is_err());
        assert!(decode_vector(&[0, 0, 0, 0, 0]).is_err());
    }

    #[test]
    fn edge_roundtrip() {
        let e = Edge {
            from: 1,
            to: 2,
            edge_type: "FRIEND".into(),
            weight: 0.5,
            properties: vec![],
            updated_at: Some(Hlc::default()),
        };
        let bytes = encode_edge(&e);
        assert_eq!(decode_edge(&bytes).unwrap(), e);
    }
}
