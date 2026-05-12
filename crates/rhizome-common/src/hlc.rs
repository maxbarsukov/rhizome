//! Hybrid Logical Clock (Kulkarni et al., 2014).
//!
//! Bounded-drift causal timestamps: `physical` tracks wall clock (ms),
//! `logical` is a tie-breaker counter that advances while wall clock
//! stands still. Total-ordered via `(physical, logical)`.
//!
//! This module contains pure logic; it is NOT thread-safe. Wrap
//! `HlcClock` in a `Mutex`/`RwLock` at the call site when sharing.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

/// A timestamp produced by an HLC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Hlc {
    /// Milliseconds since Unix epoch.
    pub physical: u64,
    /// Monotonic tie-breaker counter for same-ms events.
    pub logical: u32,
}

impl Hlc {
    pub const ZERO: Self = Self {
        physical: 0,
        logical: 0,
    };

    #[must_use]
    pub const fn new(physical: u64, logical: u32) -> Self {
        Self { physical, logical }
    }

    /// Pack into 12 bytes big-endian (sortable).
    #[must_use]
    pub fn encode(self) -> [u8; 12] {
        let mut out = [0u8; 12];
        out[0..8].copy_from_slice(&self.physical.to_be_bytes());
        out[8..12].copy_from_slice(&self.logical.to_be_bytes());
        out
    }

    #[must_use]
    pub fn decode(bytes: [u8; 12]) -> Self {
        let physical = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
        let logical = u32::from_be_bytes(bytes[8..12].try_into().unwrap());
        Self { physical, logical }
    }
}

impl Ord for Hlc {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.physical, self.logical).cmp(&(other.physical, other.logical))
    }
}

impl PartialOrd for Hlc {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Single-writer HLC generator. Reference the module docs for threading.
#[derive(Debug)]
pub struct HlcClock {
    state: Hlc,
    now_ms: fn() -> u64,
}

impl HlcClock {
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Hlc::ZERO,
            now_ms: default_now_ms,
        }
    }

    /// Inject a deterministic time source. The closure must be `fn` (no
    /// captures) so the clock stays `Send + Sync`-compatible and `Copy`-free.
    #[must_use]
    pub fn with_source(source: fn() -> u64) -> Self {
        Self {
            state: Hlc::ZERO,
            now_ms: source,
        }
    }

    /// Timestamp a local event (send, or internal write).
    pub fn tick(&mut self) -> Hlc {
        let pt = (self.now_ms)();
        let prev = self.state;
        let physical = pt.max(prev.physical);
        let logical = if physical == prev.physical {
            prev.logical.saturating_add(1)
        } else {
            0
        };
        self.state = Hlc { physical, logical };
        self.state
    }

    /// Update on receiving a message with timestamp `msg`.
    pub fn update(&mut self, msg: Hlc) -> Hlc {
        let pt = (self.now_ms)();
        let prev = self.state;
        let physical = pt.max(prev.physical).max(msg.physical);
        let logical = match (physical == prev.physical, physical == msg.physical) {
            (true, true) => prev.logical.max(msg.logical).saturating_add(1),
            (true, false) => prev.logical.saturating_add(1),
            (false, true) => msg.logical.saturating_add(1),
            (false, false) => 0,
        };
        self.state = Hlc { physical, logical };
        self.state
    }

    /// Read current state without advancing.
    #[must_use]
    pub fn peek(&self) -> Hlc {
        self.state
    }
}

impl Default for HlcClock {
    fn default() -> Self {
        Self::new()
    }
}

fn default_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    // Test helpers use static atomics to feed a deterministic clock into
    // HlcClock::with_source. Each test uses its own atomic to stay isolated.

    static T1: AtomicU64 = AtomicU64::new(0);
    fn t1() -> u64 {
        T1.load(AtomicOrdering::Relaxed)
    }

    static T2: AtomicU64 = AtomicU64::new(0);
    fn t2() -> u64 {
        T2.load(AtomicOrdering::Relaxed)
    }

    static T3: AtomicU64 = AtomicU64::new(0);
    fn t3() -> u64 {
        T3.load(AtomicOrdering::Relaxed)
    }

    static T4: AtomicU64 = AtomicU64::new(0);
    fn t4() -> u64 {
        T4.load(AtomicOrdering::Relaxed)
    }

    #[test]
    fn tick_advances_physical_when_wall_clock_moves() {
        T1.store(100, AtomicOrdering::Relaxed);
        let mut c = HlcClock::with_source(t1);
        let a = c.tick();
        assert_eq!(a, Hlc::new(100, 0));

        T1.store(200, AtomicOrdering::Relaxed);
        let b = c.tick();
        assert_eq!(b, Hlc::new(200, 0));
    }

    #[test]
    fn tick_advances_logical_when_wall_clock_is_stuck() {
        T2.store(500, AtomicOrdering::Relaxed);
        let mut c = HlcClock::with_source(t2);
        let a = c.tick();
        let b = c.tick();
        let d = c.tick();
        assert_eq!(a, Hlc::new(500, 0));
        assert_eq!(b, Hlc::new(500, 1));
        assert_eq!(d, Hlc::new(500, 2));
    }

    #[test]
    fn update_with_future_message_jumps_forward() {
        T3.store(100, AtomicOrdering::Relaxed);
        let mut c = HlcClock::with_source(t3);
        c.tick(); // (100, 0)
        let future = Hlc::new(500, 7);
        let out = c.update(future);
        // physical max = 500 (from msg), logical = msg.logical + 1
        assert_eq!(out, Hlc::new(500, 8));
    }

    #[test]
    fn update_with_equal_physical_picks_max_logical_plus_one() {
        T4.store(1000, AtomicOrdering::Relaxed);
        let mut c = HlcClock::with_source(t4);
        c.tick(); // (1000, 0)
        c.tick(); // (1000, 1)
        let out = c.update(Hlc::new(1000, 5));
        assert_eq!(out, Hlc::new(1000, 6));
    }

    #[test]
    fn encode_decode_roundtrip_preserves_order() {
        let a = Hlc::new(100, 0);
        let b = Hlc::new(100, 1);
        let d = Hlc::new(101, 0);
        assert!(a < b);
        assert!(b < d);
        // Byte order must preserve (physical, logical) ordering.
        assert!(a.encode() < b.encode());
        assert!(b.encode() < d.encode());
        assert_eq!(Hlc::decode(a.encode()), a);
        assert_eq!(Hlc::decode(d.encode()), d);
    }
}
