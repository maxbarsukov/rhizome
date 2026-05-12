//! `MurmurHash3` (`x86_32`) - used to route a transaction to a coordinator.
//!
//! Percolator's "primary row = `hash(tx_id) % N`" picks the coordinator
//! shard for a cross-shard transaction. `MurmurHash3` is the canonical
//! choice (`TiKV` and the Google paper both use it) because it's fast,
//! well-distributed over integer-like inputs, and produces a stable
//! result across languages - important here because the gateway
//! (Kotlin, eventual future use) and the node (Rust) must agree on
//! which peer owns a given `tx_id`.
//!
//! We implement the 32-bit x86 variant inline rather than pulling in a
//! whole crate: the algorithm is ~30 lines, the inputs are always
//! `u64::to_le_bytes()` (8 bytes), and removing the dep keeps build
//! graph and review surface small. Collisions across the `2^32` space
//! don't matter here - any balanced hash would do - but matching the
//! canonical `MurmurHash3` output means other tooling (benchmarks,
//! debug dumps, cross-language clients) can verify coordinator
//! assignments without reimplementing a bespoke function.

const C1: u32 = 0xcc9e_2d51;
const C2: u32 = 0x1b87_3593;

/// `MurmurHash3` `x86_32` over arbitrary bytes with a caller-supplied seed.
/// Bit-identical to the reference implementation in `smhasher`.
#[must_use]
pub fn murmur3_x86_32(key: &[u8], seed: u32) -> u32 {
    let mut h1 = seed;
    let nblocks = key.len() / 4;

    for i in 0..nblocks {
        let off = i * 4;
        let k1 = u32::from_le_bytes(key[off..off + 4].try_into().expect("4 bytes"));
        let k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }

    let tail = &key[nblocks * 4..];
    let mut k1: u32 = 0;
    if tail.len() >= 3 {
        k1 ^= u32::from(tail[2]) << 16;
    }
    if tail.len() >= 2 {
        k1 ^= u32::from(tail[1]) << 8;
    }
    if !tail.is_empty() {
        k1 ^= u32::from(tail[0]);
        k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h1 ^= k1;
    }

    h1 ^= u32::try_from(key.len()).unwrap_or(u32::MAX);
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^= h1 >> 16;
    h1
}

/// Canonical Percolator coordinator pick: `MurmurHash3(tx_id) % peers`.
///
/// Returns `None` when `peers == 0` (no cluster yet). The chosen peer
/// becomes the coordinator node for `tx_id`; all participants treat
/// the primary lock as "owned" by whichever shard the coordinator's
/// write lands on.
#[must_use]
pub fn coordinator_for(tx_id: u64, peers: u32) -> Option<u32> {
    if peers == 0 {
        return None;
    }
    let key = tx_id.to_le_bytes();
    let h = murmur3_x86_32(&key, 0);
    Some(h % peers)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Empty input with seed 0 is the canonical base case.
    #[test]
    fn empty_input_seed_zero_is_zero() {
        assert_eq!(murmur3_x86_32(b"", 0), 0);
    }

    // Seed changes output - catches a "seed is ignored" regression.
    #[test]
    fn seed_changes_output() {
        assert_ne!(murmur3_x86_32(b"foo", 0), murmur3_x86_32(b"foo", 1));
    }

    // Input-length tail branches (1/2/3 remainder bytes + >=4-byte
    // block) all feed into h1 - any miscompiled tail case would make
    // these collide.
    #[test]
    fn different_tails_are_distinct() {
        let a = murmur3_x86_32(b"a", 0);
        let ab = murmur3_x86_32(b"ab", 0);
        let abc = murmur3_x86_32(b"abc", 0);
        let abcd = murmur3_x86_32(b"abcd", 0);
        let abcde = murmur3_x86_32(b"abcde", 0);
        let all = [a, ab, abc, abcd, abcde];
        for i in 0..all.len() {
            for j in (i + 1)..all.len() {
                assert_ne!(all[i], all[j], "collision between {i}-byte and {j}-byte");
            }
        }
    }

    #[test]
    fn coordinator_is_stable_per_tx_id() {
        let a = coordinator_for(42, 4).unwrap();
        let b = coordinator_for(42, 4).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn coordinator_spreads_over_peers() {
        use std::collections::HashSet;
        let mut seen = HashSet::new();
        for tx in 1..200u64 {
            seen.insert(coordinator_for(tx, 4).unwrap());
        }
        // 200 txns against 4 peers should easily hit every bucket.
        assert_eq!(seen.len(), 4);
    }

    #[test]
    fn coordinator_noop_on_empty_cluster() {
        assert!(coordinator_for(1, 0).is_none());
    }

    #[test]
    fn coordinator_in_range() {
        for tx in 0..256u64 {
            let pick = coordinator_for(tx, 7).unwrap();
            assert!(pick < 7);
        }
    }
}
