//! Strongly-typed identifiers for graph primitives.
//!
//! All IDs are `u64` newtypes. Big-endian encoding is used on disk so
//! `RocksDB` prefix iteration is ordered.

use serde::{Deserialize, Serialize};
use std::fmt;

macro_rules! id_newtype {
    ($name:ident, $prefix:literal) => {
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub u64);

        impl $name {
            #[must_use]
            pub const fn new(v: u64) -> Self {
                Self(v)
            }

            #[must_use]
            pub const fn get(self) -> u64 {
                self.0
            }

            #[must_use]
            pub const fn to_be_bytes(self) -> [u8; 8] {
                self.0.to_be_bytes()
            }

            #[must_use]
            pub const fn from_be_bytes(bytes: [u8; 8]) -> Self {
                Self(u64::from_be_bytes(bytes))
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", $prefix, self.0)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}{}", $prefix, self.0)
            }
        }

        impl From<u64> for $name {
            fn from(v: u64) -> Self {
                Self(v)
            }
        }
    };
}

id_newtype!(VertexId, "V");
id_newtype!(EdgeId, "E");
id_newtype!(ShardId, "S");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn be_roundtrip() {
        let v = VertexId::new(0x0123_4567_89AB_CDEF);
        assert_eq!(VertexId::from_be_bytes(v.to_be_bytes()), v);
    }

    #[test]
    fn be_bytes_are_sortable() {
        let a = VertexId::new(1).to_be_bytes();
        let b = VertexId::new(2).to_be_bytes();
        let c = VertexId::new(256).to_be_bytes();
        assert!(a < b);
        assert!(b < c);
    }

    #[test]
    fn display_has_prefix() {
        assert_eq!(VertexId::new(42).to_string(), "V42");
        assert_eq!(EdgeId::new(7).to_string(), "E7");
        assert_eq!(ShardId::new(0).to_string(), "S0");
    }
}
