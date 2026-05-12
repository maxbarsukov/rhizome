//! Parity test for `pick_victim` against the shared fixture corpus.
//!
//! The same JSON (`tests/fixtures/victim-selection.json`) is consumed
//! by Kotlin in
//! `orchestrator/src/test/kotlin/.../VictimSelectorFixturesTest.kt`;
//! any divergence means fast-path (this crate) and slow-path (Kotlin
//! orchestrator) would pick different victims, which breaks ADR-004's
//! determinism assumption and can cause both implementations to abort
//! a different tx on the same cycle.

use std::fs;
use std::path::PathBuf;

use serde::Deserialize;
use transaxxxtion::{pick_victim, TxCostSnapshot, TxId};

#[derive(Debug, Deserialize)]
struct Corpus {
    cases: Vec<Case>,
}

#[derive(Debug, Deserialize)]
struct Case {
    name: String,
    cycle: Vec<u64>,
    costs: Vec<CostRow>,
    now_ms: u64,
    expected_victim: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct CostRow {
    tx_id: u64,
    op_count: u64,
    started_ms: u64,
}

#[test]
fn pick_victim_matches_shared_fixtures() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/ parent")
        .parent()
        .expect("workspace root")
        .to_path_buf();
    let path = root.join("tests/fixtures/victim-selection.json");
    let raw = fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    let corpus: Corpus = serde_json::from_str(&raw).expect("fixture JSON parse");

    assert!(
        !corpus.cases.is_empty(),
        "fixture corpus must contain at least one case"
    );

    let mut failures: Vec<String> = Vec::new();
    for case in &corpus.cases {
        let cycle: Vec<TxId> = case.cycle.iter().copied().map(TxId).collect();
        let costs: Vec<TxCostSnapshot> = case
            .costs
            .iter()
            .map(|c| TxCostSnapshot {
                tx_id: TxId(c.tx_id),
                op_count: c.op_count,
                started_ms: c.started_ms,
            })
            .collect();
        let actual = pick_victim(&cycle, &costs, case.now_ms).map(|t| t.0);
        if actual != case.expected_victim {
            failures.push(format!(
                "{}: expected {:?}, got {:?}",
                case.name, case.expected_victim, actual
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "fixture mismatches:\n{}",
        failures.join("\n")
    );
}
