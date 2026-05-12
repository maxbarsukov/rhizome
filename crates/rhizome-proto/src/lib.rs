//! Generated wire types for the rhizome v1 gRPC contracts.
//!
//! The actual Rust modules are produced by `build.rs` via `tonic_build`
//! into `OUT_DIR` and re-exported here under `rhizome::v1`.

#![allow(clippy::pedantic, clippy::nursery, clippy::all)]

pub mod rhizome {
    pub mod v1 {
        tonic::include_proto!("rhizome.v1");
    }
}

pub use rhizome::v1;

#[cfg(test)]
mod tests {
    use super::v1;
    use prost::Message;

    #[test]
    fn vertex_encode_decode_roundtrip() {
        let v = v1::Vertex {
            id: 42,
            vertex_type: "Person".into(),
            properties: vec![v1::Property {
                name: "name".into(),
                value: Some(v1::PropertyValue {
                    value: Some(v1::property_value::Value::StrVal("Pushkin".into())),
                }),
            }],
            embedding: Some(v1::VectorValue {
                components: vec![0.1, 0.2, 0.3],
            }),
            updated_at: Some(v1::Hlc {
                physical: 1_700_000_000_000,
                logical: 7,
            }),
        };

        let bytes = v.encode_to_vec();
        let back = v1::Vertex::decode(bytes.as_slice()).unwrap();
        assert_eq!(back, v);
    }

    #[test]
    fn edge_encode_decode_roundtrip() {
        let e = v1::Edge {
            from: 1,
            to: 2,
            edge_type: "FRIEND".into(),
            weight: 0.75,
            properties: vec![],
            updated_at: Some(v1::Hlc {
                physical: 123,
                logical: 0,
            }),
        };
        let bytes = e.encode_to_vec();
        assert_eq!(v1::Edge::decode(bytes.as_slice()).unwrap(), e);
    }

    #[test]
    fn property_value_oneof_variants_roundtrip() {
        use v1::property_value::Value;

        let cases = [
            Value::StrVal("s".into()),
            Value::IntVal(-123),
            Value::DoubleVal(3.14),
            Value::BoolVal(true),
            Value::TimestampMs(1_700_000_000_000),
            Value::VectorVal(v1::VectorValue {
                components: vec![1.0, 2.0],
            }),
            Value::StrList(v1::StringList {
                items: vec!["a".into(), "b".into()],
            }),
            Value::GeoVal(v1::GeoPoint {
                lat: 55.75,
                lon: 37.61,
            }),
        ];

        for v in cases {
            let pv = v1::PropertyValue { value: Some(v) };
            let bytes = pv.encode_to_vec();
            assert_eq!(v1::PropertyValue::decode(bytes.as_slice()).unwrap(), pv);
        }
    }
}
