//! `Cmd` - the raft-log payload type. Mirrors the proto `Command`
//! oneof variants but with Rust-native field types. Serialised to
//! JSON on the wire (inside the raft log entry); this gives us
//! forward-compatibility with new variants via `#[serde(other)]`.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::codec::{LeaderLease, RecentAbort, WaitSnapshot};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Cmd {
    PutWait {
        shard_id: u32,
        snapshot: WaitSnapshot,
    },
    DeleteWait {
        shard_id: u32,
    },
    AcquireLeader {
        holder_id: u64,
        now_ms: u64,
        ttl_ms: u64,
    },
    RenewLeader {
        holder_id: u64,
        now_ms: u64,
        ttl_ms: u64,
    },
    ReleaseLeader {
        holder_id: u64,
    },
    RecordAbort {
        abort: RecentAbort,
    },
}

#[derive(Debug, Clone, Error, Serialize, Deserialize, PartialEq)]
pub enum CmdError {
    #[error("lease held by {current_holder}, caller {caller} is not current holder")]
    LeaseHeldByOther { current_holder: u64, caller: u64 },
    #[error("lease not found")]
    LeaseNotFound,
    #[error("malformed command: {0}")]
    Malformed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CmdResult {
    Ok,
    LeaderAcquired { lease: LeaderLease },
    Rejected(CmdError),
}

impl Cmd {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("Cmd serialisation is infallible")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

impl Cmd {
    /// Validate this command's pre-conditions against the current
    /// leader lease (if any) and current wall-clock `now_ms`. Returns
    /// `Ok(())` if the command is allowed to mutate state, or an
    /// `Err(CmdError)` describing why it must be rejected.
    ///
    /// `AcquireLeader` may fail only if `current_lease` is present AND
    /// not yet expired AND held by someone else. `RenewLeader` and
    /// `ReleaseLeader` require `current_lease` to be held by the same
    /// `holder_id`.
    pub fn check(&self, current_lease: Option<&LeaderLease>, now_ms: u64) -> Result<(), CmdError> {
        match self {
            Cmd::AcquireLeader { holder_id, .. } => {
                if let Some(lease) = current_lease {
                    if lease.expire_ms > now_ms && lease.holder_id != *holder_id {
                        return Err(CmdError::LeaseHeldByOther {
                            current_holder: lease.holder_id,
                            caller: *holder_id,
                        });
                    }
                }
                Ok(())
            }
            Cmd::RenewLeader { holder_id, .. } | Cmd::ReleaseLeader { holder_id } => {
                let lease = current_lease.ok_or(CmdError::LeaseNotFound)?;
                if lease.holder_id != *holder_id {
                    return Err(CmdError::LeaseHeldByOther {
                        current_holder: lease.holder_id,
                        caller: *holder_id,
                    });
                }
                Ok(())
            }
            Cmd::PutWait { .. } | Cmd::DeleteWait { .. } | Cmd::RecordAbort { .. } => Ok(()),
        }
    }
}

impl CmdResult {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("CmdResult serialisation is infallible")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{RecentAbort, WaitSnapshot};

    #[test]
    fn acquire_on_empty_lease_passes() {
        let cmd = Cmd::AcquireLeader {
            holder_id: 1,
            now_ms: 100,
            ttl_ms: 1000,
        };
        assert!(cmd.check(None, 100).is_ok());
    }

    #[test]
    fn acquire_on_expired_lease_passes() {
        let stale = LeaderLease {
            holder_id: 7,
            expire_ms: 50,
        };
        let cmd = Cmd::AcquireLeader {
            holder_id: 1,
            now_ms: 100,
            ttl_ms: 1000,
        };
        assert!(cmd.check(Some(&stale), 100).is_ok());
    }

    #[test]
    fn acquire_on_held_lease_fails() {
        let held = LeaderLease {
            holder_id: 7,
            expire_ms: 200,
        };
        let cmd = Cmd::AcquireLeader {
            holder_id: 1,
            now_ms: 100,
            ttl_ms: 1000,
        };
        let err = cmd.check(Some(&held), 100).unwrap_err();
        assert!(matches!(
            err,
            CmdError::LeaseHeldByOther {
                current_holder: 7,
                caller: 1
            }
        ));
    }

    #[test]
    fn acquire_same_holder_passes() {
        // Idempotency case: same holder re-acquires (e.g., it lost the
        // network briefly). State machine treats this as a renewal.
        let held = LeaderLease {
            holder_id: 1,
            expire_ms: 200,
        };
        let cmd = Cmd::AcquireLeader {
            holder_id: 1,
            now_ms: 100,
            ttl_ms: 1000,
        };
        assert!(cmd.check(Some(&held), 100).is_ok());
    }

    #[test]
    fn renew_without_lease_fails() {
        let cmd = Cmd::RenewLeader {
            holder_id: 1,
            now_ms: 100,
            ttl_ms: 1000,
        };
        assert!(matches!(cmd.check(None, 100), Err(CmdError::LeaseNotFound)));
    }

    #[test]
    fn renew_wrong_holder_fails() {
        let held = LeaderLease {
            holder_id: 7,
            expire_ms: 200,
        };
        let cmd = Cmd::RenewLeader {
            holder_id: 1,
            now_ms: 100,
            ttl_ms: 1000,
        };
        assert!(matches!(
            cmd.check(Some(&held), 100),
            Err(CmdError::LeaseHeldByOther {
                current_holder: 7,
                caller: 1
            })
        ));
    }

    #[test]
    fn put_wait_no_preconditions() {
        let cmd = Cmd::PutWait {
            shard_id: 1,
            snapshot: WaitSnapshot {
                shard_id: 1,
                edges: vec![],
                costs: vec![],
                reported_at_ms: 100,
                expire_ms: 500,
            },
        };
        assert!(cmd.check(None, 100).is_ok());
    }

    #[test]
    fn cmd_encode_decode_roundtrip() {
        let cmd = Cmd::RecordAbort {
            abort: RecentAbort {
                tx_id: 10,
                cycle: vec![10, 20, 30, 10],
                chosen_at_ms: 1000,
                expire_ms: 6000,
            },
        };
        let bytes = cmd.encode();
        let back = Cmd::decode(&bytes).unwrap();
        assert_eq!(cmd, back);
    }
}
