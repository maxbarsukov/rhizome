//! Key layout for the raft meta column family.
//!
//! `CF_RAFT_LOG` uses the `[group:4][index:8]` big-endian scheme from
//! `bedrock::keys::raft_log_key` - inherited, not redefined here.
//!
//! `CF_RAFT_META` holds a handful of per-group singletons. Each key
//! is a single-byte tag followed by the group id, big-endian, so
//! different groups never collide and each singleton has one row.
//!
//! | tag  | meaning                       |
//! |------|-------------------------------|
//! | 0x01 | `HardState`      (term, vote) |
//! | 0x02 | `ConfState`      (voters/learners) |
//! | 0x03 | Snapshot metadata (index, term, data) |
//! | 0x04 | Truncated state  (first_index, term) |

const TAG_HARD_STATE: u8 = 0x01;
const TAG_CONF_STATE: u8 = 0x02;
const TAG_SNAPSHOT: u8 = 0x03;
const TAG_TRUNCATED: u8 = 0x04;

const TAG_LEN: usize = 1;
const GROUP_LEN: usize = 4;
pub const META_KEY_LEN: usize = TAG_LEN + GROUP_LEN;

fn tagged(tag: u8, group: u32) -> [u8; META_KEY_LEN] {
    let mut out = [0u8; META_KEY_LEN];
    out[0] = tag;
    out[1..].copy_from_slice(&group.to_be_bytes());
    out
}

#[must_use]
pub fn hard_state_key(group: u32) -> [u8; META_KEY_LEN] {
    tagged(TAG_HARD_STATE, group)
}

#[must_use]
pub fn conf_state_key(group: u32) -> [u8; META_KEY_LEN] {
    tagged(TAG_CONF_STATE, group)
}

#[must_use]
pub fn snapshot_key(group: u32) -> [u8; META_KEY_LEN] {
    tagged(TAG_SNAPSHOT, group)
}

/// Records `(first_index, first_term)` after a log compaction so we
/// can answer `Storage::first_index` / `Storage::term(first_index-1)`
/// without scanning the log CF.
#[must_use]
pub fn truncated_state_key(group: u32) -> [u8; META_KEY_LEN] {
    tagged(TAG_TRUNCATED, group)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_are_disjoint_across_keys() {
        let g = 7;
        let keys = [
            hard_state_key(g),
            conf_state_key(g),
            snapshot_key(g),
            truncated_state_key(g),
        ];
        for i in 0..keys.len() {
            for j in (i + 1)..keys.len() {
                assert_ne!(keys[i], keys[j]);
            }
        }
    }

    #[test]
    fn group_id_is_big_endian() {
        let k = hard_state_key(0x0102_0304);
        assert_eq!(&k[1..], &[0x01, 0x02, 0x03, 0x04]);
    }
}
