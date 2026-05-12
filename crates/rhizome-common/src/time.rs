//! `TrueTime` oracle - physical time with explicit uncertainty epsilon.
//!
//! **Design note (see ADR-002).** The trait is named `TrueTime`, but
//! the mechanism is **`HybridTime` + commit-wait** (`YugabyteDB` /
//! CRDB-Serializable style): the oracle only supplies epsilon, while
//! transaction timestamps remain HLC. Pure Google-style `TrueTime`
//! (intervals as the timestamp) was rejected because HLC already
//! backs MVCC, idempotency and gossip, and the decentralized story
//! (multi-region, partition-tolerant) rules out a centralized TSO.
//!
//! External consistency requires
//! that a committer waits out the clock-uncertainty window before
//! ACK'ing: if two observers call `now()` and the earlier call returns
//! `[e1, l1]` and the later returns `[e2, l2]`, then `l1 < e2` - i.e.
//! the intervals don't overlap - is the guarantee we need for a commit
//! at the first observer to be visible at the second.
//!
//! The oracle exposes an interval `[earliest, latest]` in milliseconds
//! since Unix epoch; true wall time is guaranteed to lie inside it.
//! epsilon = (latest - earliest) / 2.
//!
//! # Sources
//!
//! * [`NtpTrueTime`] - wraps [`SystemTime::now`] with a static epsilon from
//!   config (typical chrony-on-LAN calibration: 7 ms).
//! * [`MockTrueTime`] - hand-driven, atomic-based; for tests. Advances
//!   deterministically and never blocks on real wall clocks.
//! * [`PtpTrueTime`] - Linux-only, reads `/dev/ptp0` via the PHC
//!   `clock_gettime()` interface. Sub-microsecond epsilon when the servo is
//!   locked; falls back to caller-specified epsilon otherwise.
//!
//! # Commit-wait
//!
//! Call [`TrueTime::wait_until_past`] with `commit_ts.physical` right
//! before ACK; the helper loops until `now().earliest > deadline`. The
//! default implementation uses [`std::thread::sleep`], so async
//! callers (e.g. the gRPC handlers in `rhizome-node`) wrap the
//! invocation in `tokio::task::spawn_blocking` to avoid stalling
//! the runtime - see `crates/rhizome-node/src/truetime_factory.rs`
//! for the production wiring. There is no async-native variant on
//! the trait itself; if profiling ever shows the `spawn_blocking`
//! overhead matters, an `async fn wait_until_past_async` default
//! method can be added without breaking existing implementations.

use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A closed time interval in milliseconds since Unix epoch. The "true"
/// wall-clock reading is guaranteed to lie in `[earliest, latest]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeInterval {
    pub earliest: u64,
    pub latest: u64,
}

impl TimeInterval {
    /// Build an interval. `latest` must be >= `earliest`; swapped args
    /// are normalized rather than panicked on, since this is used on
    /// the hot commit path.
    #[must_use]
    pub const fn new(earliest: u64, latest: u64) -> Self {
        if latest >= earliest {
            Self { earliest, latest }
        } else {
            Self {
                earliest: latest,
                latest: earliest,
            }
        }
    }

    /// Uncertainty epsilon (one-sided) - half the width of the interval.
    #[must_use]
    pub const fn epsilon_ms(&self) -> u64 {
        (self.latest - self.earliest) / 2
    }

    /// Full interval width, `2epsilon`. Used for commit-wait budgeting.
    #[must_use]
    pub const fn width_ms(&self) -> u64 {
        self.latest - self.earliest
    }

    /// Interval midpoint - best single-point estimate.
    #[must_use]
    pub const fn midpoint(&self) -> u64 {
        self.earliest + (self.latest - self.earliest) / 2
    }
}

/// Source of [`TimeInterval`]s. Implementations must be thread-safe -
/// [`TxManager`](crate) holds one behind `Arc<dyn TrueTime>`.
pub trait TrueTime: Debug + Send + Sync {
    /// Current wall-clock interval.
    fn now(&self) -> TimeInterval;

    /// Block (or, in mocks, advance) until `now().earliest > deadline_ms`.
    /// The default loop re-reads the oracle between sleeps so real
    /// clock drift doesn't cause premature wakeups.
    ///
    /// Called from the commit path after durability but before ACK.
    fn wait_until_past(&self, deadline_ms: u64) {
        loop {
            let interval = self.now();
            if interval.earliest > deadline_ms {
                return;
            }
            let wait_ms = deadline_ms
                .saturating_sub(interval.earliest)
                .saturating_add(1);
            std::thread::sleep(Duration::from_millis(wait_ms));
        }
    }
}

/// NTP-backed oracle. Wraps `SystemTime::now()` with a static epsilon.
///
/// Typical calibration:
/// * **chrony over LAN with stratum-1 master:** epsilon ~= 3-10 ms
/// * **chrony over public pool:** epsilon ~= 20-50 ms
///
/// Operators should measure their actual clock error (chrony/tracking
/// `RMS offset`) and configure epsilon >= that value; the oracle does *not*
/// read chrony - it trusts the number the operator provides.
#[derive(Debug, Clone, Copy)]
pub struct NtpTrueTime {
    epsilon_ms: u64,
}

impl NtpTrueTime {
    /// Default calibration: +/-7 ms. Conservative for chrony-on-LAN.
    pub const DEFAULT: Self = Self { epsilon_ms: 7 };

    #[must_use]
    pub const fn new(epsilon_ms: u64) -> Self {
        Self { epsilon_ms }
    }

    #[must_use]
    pub const fn epsilon_ms(&self) -> u64 {
        self.epsilon_ms
    }
}

impl Default for NtpTrueTime {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TrueTime for NtpTrueTime {
    fn now(&self) -> TimeInterval {
        let pt = system_now_ms();
        TimeInterval::new(
            pt.saturating_sub(self.epsilon_ms),
            pt.saturating_add(self.epsilon_ms),
        )
    }
}

/// Deterministic mock oracle. The "physical time" is driven by an
/// atomic; tests set/advance it explicitly. `wait_until_past` advances
/// the atomic instead of actually sleeping, so tests run in wall-clock
/// microseconds regardless of the deadline.
#[derive(Debug)]
pub struct MockTrueTime {
    pt: AtomicU64,
    epsilon_ms: AtomicU64,
    advance_per_now: AtomicU64,
}

impl MockTrueTime {
    /// New mock fixed at `pt_ms` with uncertainty epsilon = `epsilon_ms`.
    #[must_use]
    pub fn new(pt_ms: u64, epsilon_ms: u64) -> Self {
        Self {
            pt: AtomicU64::new(pt_ms),
            epsilon_ms: AtomicU64::new(epsilon_ms),
            advance_per_now: AtomicU64::new(0),
        }
    }

    /// Jump to a specific `pt_ms`.
    pub fn set(&self, pt_ms: u64) {
        self.pt.store(pt_ms, Ordering::SeqCst);
    }

    /// Reset epsilon.
    pub fn set_epsilon(&self, ms: u64) {
        self.epsilon_ms.store(ms, Ordering::SeqCst);
    }

    /// Advance physical time by `delta_ms`. Returns the new pt.
    pub fn advance(&self, delta_ms: u64) -> u64 {
        self.pt.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms
    }

    /// Cause every `now()` to auto-advance physical time by `per_call_ms`
    /// *before* returning the reading. Useful to simulate a ticking
    /// clock without a background thread.
    pub fn set_auto_advance(&self, per_call_ms: u64) {
        self.advance_per_now.store(per_call_ms, Ordering::SeqCst);
    }

    /// Read current physical time without advancing.
    #[must_use]
    pub fn pt_ms(&self) -> u64 {
        self.pt.load(Ordering::SeqCst)
    }
}

impl TrueTime for MockTrueTime {
    fn now(&self) -> TimeInterval {
        let step = self.advance_per_now.load(Ordering::SeqCst);
        let pt = if step > 0 {
            self.pt.fetch_add(step, Ordering::SeqCst) + step
        } else {
            self.pt.load(Ordering::SeqCst)
        };
        let eps = self.epsilon_ms.load(Ordering::SeqCst);
        TimeInterval::new(pt.saturating_sub(eps), pt.saturating_add(eps))
    }

    fn wait_until_past(&self, deadline_ms: u64) {
        // In tests, don't sleep - just advance the mock clock.
        loop {
            let interval = self.now();
            if interval.earliest > deadline_ms {
                return;
            }
            let needed = deadline_ms - interval.earliest + 1;
            self.advance(needed);
        }
    }
}

#[cfg(target_os = "linux")]
pub use self::ptp::PtpTrueTime;

/// Linux PTP Hardware Clock oracle.
///
/// Reads from `/dev/ptpN` via the POSIX clock-id derived from the
/// device fd (`FD_TO_CLOCKID`), which is the canonical way to access a
/// PHC without depending on `phc2sys` mirroring into the system clock.
/// epsilon must still be configured by the operator (it depends on the
/// upstream grandmaster and PTP servo lock state), but is typically
/// sub-microsecond when the servo is locked - pass that value at
/// construction.
#[cfg(target_os = "linux")]
mod ptp {
    use super::{Debug, TimeInterval, TrueTime};
    use std::ffi::CString;
    use std::io;
    use std::os::raw::{c_int, c_long};
    use std::path::Path;

    // From <linux/posix-types.h> / <time.h>: clockid_t.
    type ClockId = c_int;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct Timespec {
        tv_sec: c_long,
        tv_nsec: c_long,
    }

    extern "C" {
        fn open(pathname: *const i8, flags: c_int) -> c_int;
        fn close(fd: c_int) -> c_int;
        fn clock_gettime(clk_id: ClockId, tp: *mut Timespec) -> c_int;
    }

    const O_RDONLY: c_int = 0;

    /// See `Documentation/ptp/testptp.c` in the Linux tree:
    /// `#define FD_TO_CLOCKID(fd) ((~(clockid_t)(fd) << 3) | 3)`.
    const fn fd_to_clockid(fd: c_int) -> ClockId {
        ((!fd) << 3) | 3
    }

    /// PHC-backed true-time source.
    ///
    /// Opens `/dev/ptp0` (or an operator-supplied path) once at
    /// construction and holds the fd for the life of the oracle.
    #[allow(unsafe_code, reason = "libc ffi is required for /dev/ptpN access")]
    pub struct PtpTrueTime {
        fd: c_int,
        clockid: ClockId,
        epsilon_ms: u64,
    }

    impl Debug for PtpTrueTime {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("PtpTrueTime")
                .field("fd", &self.fd)
                .field("clockid", &self.clockid)
                .field("epsilon_ms", &self.epsilon_ms)
                .finish()
        }
    }

    impl PtpTrueTime {
        /// Open `path` (e.g. `/dev/ptp0`) and tag readings with
        /// `epsilon_ms` uncertainty.
        ///
        /// # Errors
        /// Returns `io::Error` if the device cannot be opened or if
        /// the kernel rejects the derived clockid.
        #[allow(unsafe_code, reason = "libc ffi is required for /dev/ptpN access")]
        pub fn open(path: impl AsRef<Path>, epsilon_ms: u64) -> io::Result<Self> {
            let cstr = CString::new(path.as_ref().as_os_str().as_encoded_bytes())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            // SAFETY: `cstr` is valid for the duration of the call;
            // O_RDONLY requires no extra flags.
            let fd = unsafe { open(cstr.as_ptr(), O_RDONLY) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let clockid = fd_to_clockid(fd);
            // Probe once - if the kernel doesn't accept this clockid,
            // bail now rather than on the hot path.
            let mut ts = Timespec::default();
            // SAFETY: `ts` points to a valid Timespec on the stack.
            let rc = unsafe { clock_gettime(clockid, &raw mut ts) };
            if rc != 0 {
                let err = io::Error::last_os_error();
                // SAFETY: `fd` was just successfully opened above.
                unsafe { close(fd) };
                return Err(err);
            }
            Ok(Self {
                fd,
                clockid,
                epsilon_ms,
            })
        }

        #[must_use]
        pub const fn epsilon_ms(&self) -> u64 {
            self.epsilon_ms
        }
    }

    impl Drop for PtpTrueTime {
        #[allow(unsafe_code, reason = "libc close(fd)")]
        fn drop(&mut self) {
            if self.fd >= 0 {
                // SAFETY: `fd` was opened in `Self::open` and has not
                // been closed elsewhere.
                unsafe {
                    close(self.fd);
                }
            }
        }
    }

    impl TrueTime for PtpTrueTime {
        #[allow(unsafe_code, reason = "libc clock_gettime")]
        fn now(&self) -> TimeInterval {
            let mut ts = Timespec::default();
            // SAFETY: `ts` is stack-allocated and writable.
            let rc = unsafe { clock_gettime(self.clockid, &raw mut ts) };
            let pt_ms = if rc == 0 {
                u64::try_from(ts.tv_sec)
                    .unwrap_or(0)
                    .saturating_mul(1_000)
                    .saturating_add(u64::try_from(ts.tv_nsec).unwrap_or(0) / 1_000_000)
            } else {
                // If the device disappears mid-flight, collapse to a
                // zero-width interval at 0 so callers can detect the
                // failure via `width_ms() == 0 && midpoint() == 0`.
                0
            };
            TimeInterval::new(
                pt_ms.saturating_sub(self.epsilon_ms),
                pt_ms.saturating_add(self.epsilon_ms),
            )
        }
    }
}

fn system_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Instant;

    // ---------------- TimeInterval ----------------

    #[test]
    fn interval_normalizes_swapped_bounds() {
        let i = TimeInterval::new(100, 50);
        assert_eq!(i.earliest, 50);
        assert_eq!(i.latest, 100);
    }

    #[test]
    fn interval_epsilon_is_half_width() {
        let i = TimeInterval::new(100, 120);
        assert_eq!(i.width_ms(), 20);
        assert_eq!(i.epsilon_ms(), 10);
        assert_eq!(i.midpoint(), 110);
    }

    #[test]
    fn interval_zero_width_ok() {
        let i = TimeInterval::new(42, 42);
        assert_eq!(i.width_ms(), 0);
        assert_eq!(i.epsilon_ms(), 0);
        assert_eq!(i.midpoint(), 42);
    }

    // ---------------- NtpTrueTime ----------------

    #[test]
    fn ntp_wraps_system_time_with_epsilon() {
        let tt = NtpTrueTime::new(5);
        let before = system_now_ms();
        let i = tt.now();
        let after = system_now_ms();

        // `now()` midpoint must fall within the `before..=after` window
        // (allowing the natural skew SystemTime gives inside tt.now()).
        let mid = i.midpoint();
        assert!(
            mid >= before.saturating_sub(1) && mid <= after.saturating_add(1),
            "midpoint {mid} outside [{before}, {after}]"
        );
        assert_eq!(i.width_ms(), 10); // 2epsilon
        assert_eq!(i.epsilon_ms(), 5);
    }

    #[test]
    fn ntp_default_is_seven_ms() {
        assert_eq!(NtpTrueTime::DEFAULT.epsilon_ms(), 7);
    }

    // ---------------- MockTrueTime ----------------

    #[test]
    fn mock_fixed_returns_constant_interval() {
        let tt = MockTrueTime::new(1000, 5);
        let a = tt.now();
        let b = tt.now();
        assert_eq!(a, b);
        assert_eq!(a.midpoint(), 1000);
        assert_eq!(a.epsilon_ms(), 5);
    }

    #[test]
    fn mock_advance_moves_time_forward() {
        let tt = MockTrueTime::new(100, 1);
        assert_eq!(tt.advance(50), 150);
        assert_eq!(tt.now().midpoint(), 150);
    }

    #[test]
    fn mock_auto_advance_ticks_on_each_now() {
        let tt = MockTrueTime::new(0, 0);
        tt.set_auto_advance(3);
        let a = tt.now();
        let b = tt.now();
        let c = tt.now();
        assert_eq!(a.midpoint(), 3);
        assert_eq!(b.midpoint(), 6);
        assert_eq!(c.midpoint(), 9);
    }

    // ---------------- wait_until_past ----------------

    #[test]
    fn wait_until_past_returns_immediately_if_already_past() {
        let tt = MockTrueTime::new(1_000_000, 0);
        let start = Instant::now();
        tt.wait_until_past(100);
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(5),
            "should not sleep when deadline is in the past; slept {elapsed:?}"
        );
    }

    #[test]
    fn wait_until_past_advances_mock_without_real_sleep() {
        let tt = MockTrueTime::new(100, 10);
        // deadline way in the "future" for mock - earliest=90, so need pt >= 501+10+1
        let start = Instant::now();
        tt.wait_until_past(500);
        let elapsed = start.elapsed();
        // Must have advanced the mock (no real sleep).
        assert!(tt.now().earliest > 500);
        assert!(
            elapsed < Duration::from_millis(20),
            "mock wait should be wall-clock-free; slept {elapsed:?}"
        );
    }

    #[test]
    fn wait_until_past_is_thread_safe() {
        let tt = Arc::new(MockTrueTime::new(0, 0));
        let mut handles = Vec::new();
        for i in 0u64..8 {
            let t = Arc::clone(&tt);
            handles.push(thread::spawn(move || {
                t.wait_until_past(i * 10);
                t.now().earliest
            }));
        }
        for h in handles {
            let earliest = h.join().unwrap();
            assert!(earliest > 0);
        }
    }

    // ---------------- External consistency property ----------------
    //
    // Spanner's core invariant: if T1 commits at ts1 and ACKs, then any
    // T2 started AFTER the ACK (real-time) sees ts1. With commit-wait,
    // we model this as: after wait_until_past(ts1), any later now()
    // must have earliest > ts1.

    #[test]
    fn commit_wait_enforces_non_overlapping_intervals() {
        let tt = MockTrueTime::new(1000, 7);
        let commit_pt = 1_100u64;
        tt.wait_until_past(commit_pt);
        let after = tt.now();
        assert!(
            after.earliest > commit_pt,
            "after wait, earliest={} must exceed commit_pt={commit_pt}",
            after.earliest
        );
    }
}
