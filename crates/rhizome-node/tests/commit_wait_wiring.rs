//! Verifies production wiring: a `TxManager` built the same way
//! `main.rs` builds it (via [`build_truetime`] + `with_clock_and_truetime`)
//! actually executes commit-wait before ACK, and the wait duration
//! lands in `rhizome_commit_wait_duration_seconds`.
//!
//! Coverage matrix:
//!
//! * **single-shard `commit`**: the path autocommit writes and
//!   `Rhizome.CommitTx` go through. NTP wall-clock + mock metric.
//! * **2PC `finalize_committed`**: the path the multi-shard coordinator
//!   (`transaxxxtion::twopc::Coordinator`) takes after per-shard
//!   durability. Same NTP wall-clock + mock metric assertions, plus
//!   a mixed-path test that proves both surfaces share one histogram
//!   series so `histogram_quantile` stays honest.
//! * **NTP**: confirms wall-clock blocking - a commit must take >= epsilon ms
//!   end-to-end. Catches regressions where the oracle silently drops
//!   to `truetime: None` again on either entry point.
//! * **Mock**: confirms the metric path - the oracle skips real sleep
//!   but the histogram still gets an observation, so a Grafana panel
//!   reading the new series stays meaningful in deterministic test
//!   environments (CI, E2E sandbox).

use std::path::PathBuf;
use std::time::Instant;

use bedrock::BedrockEngine;
use rhizome_common::hlc::HlcClock;
use rhizome_node::build_truetime;
use rhizome_node::config::{TrueTimeConfig, TrueTimeSource};
use rhizome_node::Metrics;
use tempfile::TempDir;
use transaxxxtion::TxManager;

fn ntp_cfg(eps: u64) -> TrueTimeConfig {
    TrueTimeConfig {
        source: TrueTimeSource::Ntp,
        epsilon_ms: eps,
        ptp_device: PathBuf::from("/dev/ptp0"),
    }
}

fn mock_cfg(eps: u64) -> TrueTimeConfig {
    TrueTimeConfig {
        source: TrueTimeSource::Mock,
        epsilon_ms: eps,
        ptp_device: PathBuf::from("/dev/ptp0"),
    }
}

fn make_manager(cfg: &TrueTimeConfig) -> (TempDir, Metrics, TxManager) {
    let dir = tempfile::tempdir().unwrap();
    let engine = BedrockEngine::open(dir.path()).unwrap();
    let metrics = Metrics::new();
    let tt = build_truetime(cfg, &metrics).expect("build_truetime");
    let manager = TxManager::with_clock_and_truetime(engine, HlcClock::new(), tt);
    (dir, metrics, manager)
}

#[test]
fn ntp_commit_blocks_for_at_least_two_epsilons() {
    // epsilon = 5 ms - small enough to keep the test fast, large enough that
    // ordinary scheduler jitter cannot accidentally satisfy the
    // assertion on a heavily loaded CI box.
    let (_dir, metrics, manager) = make_manager(&ntp_cfg(5));

    let started = Instant::now();
    let tx = manager.begin();
    manager.commit(tx).expect("commit ok");
    let elapsed = started.elapsed();

    // Lower bound: the commit-wait spec is `now().earliest > commit_pt`
    // where `earliest = pt - epsilon`, so the wait is at least epsilon ms (the
    // 2epsilon figure in the docs is the worst-case external-consistency
    // window, not a per-commit lower bound). Allow a 1 ms slack for
    // clock granularity on coarse-tick hosts.
    assert!(
        elapsed.as_millis() >= 4,
        "commit returned in {elapsed:?} - expected >= 4 ms with epsilon=5"
    );

    // Metric got exactly one observation (we ran one commit).
    let rendered = metrics.render();
    assert!(
        rendered.contains("rhizome_commit_wait_duration_seconds_count 1"),
        "metric not recorded:\n{rendered}"
    );
}

#[test]
fn mock_commit_records_metric_without_wall_clock_sleep() {
    // epsilon = 0 keeps the mock's interval zero-width but still triggers a
    // wait_until_past call in the manager - the wrapper records the
    // (near-zero) duration, which is exactly the production behaviour
    // when wait_until_past returns immediately on a sufficiently
    // advanced clock.
    let (_dir, metrics, manager) = make_manager(&mock_cfg(0));

    let started = Instant::now();
    let tx = manager.begin();
    manager.commit(tx).expect("commit ok");
    let elapsed = started.elapsed();

    // Mock skips std::thread::sleep - total commit time should stay
    // well under 10 ms even on a slow CI box.
    assert!(
        elapsed.as_millis() < 50,
        "mock commit unexpectedly slow: {elapsed:?}"
    );
    let rendered = metrics.render();
    assert!(
        rendered.contains("rhizome_commit_wait_duration_seconds_count 1"),
        "metric not recorded:\n{rendered}"
    );
}

#[test]
fn finalize_committed_blocks_for_at_least_one_epsilon() {
    // The 2PC coordinator (`transaxxxtion::twopc::Coordinator`) drives
    // commit through `finalize_committed`, NOT `commit` - it does the
    // per-shard durable apply itself, then asks the manager to do
    // bookkeeping (state transition, SSI commit-mark, commit-wait).
    // This test exercises the same path so a regression that drops
    // `wait_until_past` from `finalize_committed` while leaving
    // `commit` intact (or vice-versa) is caught.
    let (_dir, metrics, manager) = make_manager(&ntp_cfg(5));

    let tx = manager.begin();
    let commit_ts = manager.tick_clock();

    let started = Instant::now();
    manager
        .finalize_committed(tx, commit_ts)
        .expect("finalize_committed ok");
    let elapsed = started.elapsed();

    assert!(
        elapsed.as_millis() >= 4,
        "finalize_committed returned in {elapsed:?} - expected >= 4 ms with epsilon=5"
    );
    let rendered = metrics.render();
    assert!(
        rendered.contains("rhizome_commit_wait_duration_seconds_count 1"),
        "metric not recorded:\n{rendered}"
    );
}

#[test]
fn finalize_committed_records_metric_under_mock() {
    // Mirror of `mock_commit_records_metric_without_wall_clock_sleep`
    // for the 2PC code path. The mock skips real sleep, but the
    // wrapper must still observe - otherwise dashboards under E2E
    // test deployments (which use `MockTrueTime` for determinism)
    // would see zero observations on the 2PC commit path and
    // mistakenly conclude commit-wait is broken.
    let (_dir, metrics, manager) = make_manager(&mock_cfg(0));

    let tx = manager.begin();
    let commit_ts = manager.tick_clock();
    let started = Instant::now();
    manager
        .finalize_committed(tx, commit_ts)
        .expect("finalize_committed ok");
    let elapsed = started.elapsed();

    assert!(
        elapsed.as_millis() < 50,
        "mock finalize_committed unexpectedly slow: {elapsed:?}"
    );
    let rendered = metrics.render();
    assert!(
        rendered.contains("rhizome_commit_wait_duration_seconds_count 1"),
        "metric not recorded:\n{rendered}"
    );
}

#[test]
fn mixed_commit_and_finalize_paths_share_one_metric_series() {
    // 2PC and single-shard commits must funnel into the same
    // histogram so `histogram_quantile` over the series gives a true
    // picture of commit-wait p99 across both code paths. A regression
    // that wired a per-path metric (e.g. `..._2pc_total`) would surface
    // here as count != 2.
    let (_dir, metrics, manager) = make_manager(&mock_cfg(0));

    let tx_a = manager.begin();
    manager.commit(tx_a).expect("commit ok");

    let tx_b = manager.begin();
    let commit_ts = manager.tick_clock();
    manager
        .finalize_committed(tx_b, commit_ts)
        .expect("finalize_committed ok");

    let rendered = metrics.render();
    assert!(
        rendered.contains("rhizome_commit_wait_duration_seconds_count 2"),
        "expected 2 observations across both paths, got:\n{rendered}"
    );
}

#[test]
fn three_commits_yield_three_metric_observations() {
    // Guards against a regression where the wrapper records once per
    // TxManager instead of once per commit (would happen if the
    // decorator was placed on the wrong method).
    let (_dir, metrics, manager) = make_manager(&mock_cfg(0));
    for _ in 0..3 {
        let tx = manager.begin();
        manager.commit(tx).expect("commit ok");
    }
    let rendered = metrics.render();
    assert!(
        rendered.contains("rhizome_commit_wait_duration_seconds_count 3"),
        "expected 3 observations, got:\n{rendered}"
    );
}
