"""Chaos-resilience for the hybrid deadlock-detection control plane.

Drives a write workload through the gateway, kills one or more services
mid-flight, and asserts the ADR-003 invariant: no transaction stalls
beyond max(50ms, 5s, 30s) = 30 s. Opt-in via RHIZOME_E2E_CHAOS=1.
"""
from __future__ import annotations

import os
import random
import statistics
import threading
import time
from dataclasses import dataclass, field
from typing import Iterable

import pytest

from conftest import (
    GATEWAY_URL,
    GatewayClient,
    _compose,
    _wait_for_health,
)


FAST_PATH_SLA_S = 0.050
SLOW_PATH_SLA_S = 5.0
LOCK_TTL_S = 30.0
INVARIANT_MAX_LATENCY_S = max(FAST_PATH_SLA_S, SLOW_PATH_SLA_S, LOCK_TTL_S)

WORKER_COUNT = 4
PRE_KILL_WARMUP_S = 5.0
POST_KILL_DRAIN_S = 8.0
PER_OP_TIMEOUT_S = LOCK_TTL_S

CREATE_VERTEX = (
    "mutation($i: VertexInput!) { createVertex(input: $i) { id } }"
)


def _vinput(i: int) -> dict:
    return {"id": i, "type": "Person", "properties": []}


@dataclass
class OpResult:
    op_id: int
    started_at: float
    duration_s: float
    success: bool
    status: int | None
    error: str | None = None


@dataclass
class ScenarioOutcome:
    label: str
    results: list[OpResult] = field(default_factory=list)

    @property
    def total(self) -> int:
        return len(self.results)

    @property
    def successes(self) -> int:
        return sum(1 for r in self.results if r.success)

    @property
    def max_latency_s(self) -> float:
        return max((r.duration_s for r in self.results), default=0.0)

    @property
    def p99_latency_s(self) -> float:
        if not self.results:
            return 0.0
        latencies = sorted(r.duration_s for r in self.results)
        idx = max(0, int(len(latencies) * 0.99) - 1)
        return latencies[idx]

    @property
    def success_rate(self) -> float:
        return self.successes / self.total if self.total else 0.0


def _workload_loop(
    base_id: int,
    stop_event: threading.Event,
    sink: list[OpResult],
    sink_lock: threading.Lock,
) -> None:
    client = GatewayClient(url=GATEWAY_URL, headers={})
    op_offset = 0
    while not stop_event.is_set():
        op_offset += 1
        vid = (base_id + op_offset) & 0x7FFF_FFFF_FFFF_FFFF
        started = time.monotonic()
        ok = False
        status: int | None = None
        err: str | None = None
        try:
            resp = client.post(CREATE_VERTEX, {"i": _vinput(vid)})
            status = resp.status_code
            if resp.status_code == 200:
                body = resp.json()
                ok = "errors" not in body and body.get("data") is not None
                if not ok:
                    err = (body.get("errors") or [{"message": "?"}])[0].get(
                        "message", "?"
                    )
            else:
                err = f"http_{resp.status_code}"
        except Exception as e:
            err = repr(e)[:200]
        finished = time.monotonic()
        with sink_lock:
            sink.append(
                OpResult(
                    op_id=op_offset,
                    started_at=started,
                    duration_s=finished - started,
                    success=ok,
                    status=status,
                    error=err,
                )
            )


def _run_chaos_scenario(
    label: str,
    kill_targets: Iterable[str],
    base_id: int,
    inter_kill_s: float = 4.0,
) -> ScenarioOutcome:
    stop_event = threading.Event()
    sink: list[OpResult] = []
    sink_lock = threading.Lock()
    workers = [
        threading.Thread(
            target=_workload_loop,
            args=(
                base_id + worker_idx * 0x0001_0000_0000,
                stop_event,
                sink,
                sink_lock,
            ),
            daemon=True,
            name=f"chaos-worker-{worker_idx}",
        )
        for worker_idx in range(WORKER_COUNT)
    ]
    for w in workers:
        w.start()

    killed: list[str] = []
    try:
        time.sleep(PRE_KILL_WARMUP_S)
        for target in kill_targets:
            _compose("kill", target, check=False)
            killed.append(target)
            time.sleep(inter_kill_s)
        time.sleep(POST_KILL_DRAIN_S)
    finally:
        stop_event.set()
        for w in workers:
            w.join(timeout=PER_OP_TIMEOUT_S + 5.0)
        for target in killed:
            _compose("start", target, check=False)
        try:
            _wait_for_health()
        except Exception:
            pass
        time.sleep(2.0)

    return ScenarioOutcome(label=label, results=sink)


def _assert_invariants(outcome: ScenarioOutcome) -> None:
    assert outcome.total > 0, f"{outcome.label}: zero ops recorded"
    assert outcome.max_latency_s < INVARIANT_MAX_LATENCY_S, (
        f"{outcome.label}: max op latency {outcome.max_latency_s:.2f}s "
        f"exceeds invariant {INVARIANT_MAX_LATENCY_S}s "
        f"(p99={outcome.p99_latency_s:.2f}s, total={outcome.total})"
    )
    assert outcome.success_rate > 0.0, (
        f"{outcome.label}: zero success rate - workload went dark"
    )


def _skip_if_external() -> None:
    if os.environ.get("RHIZOME_E2E_EXTERNAL") == "1":
        pytest.skip(
            "chaos test stops/starts containers; EXTERNAL mode forbids it"
        )


@pytest.mark.chaos
def test_chaos_orchestrator_leader_kill(compose_up, unique_id):
    """Killing the leader forces the follower to claim the lease within lease_ttl_ms."""
    _skip_if_external()
    outcome = _run_chaos_scenario(
        label="kill-orchestrator1",
        kill_targets=["orchestrator1"],
        base_id=unique_id,
    )
    _assert_invariants(outcome)


@pytest.mark.chaos
def test_chaos_metastore_kill(compose_up, unique_id):
    """One metastore replica down: remaining two form quorum, client rotates if needed."""
    _skip_if_external()
    outcome = _run_chaos_scenario(
        label="kill-metastore1",
        kill_targets=["metastore1"],
        base_id=unique_id,
    )
    _assert_invariants(outcome)


@pytest.mark.chaos
def test_chaos_node_kill(compose_up, unique_id):
    """Data-plane node down: surviving voters re-elect, gateway re-routes."""
    _skip_if_external()
    outcome = _run_chaos_scenario(
        label="kill-node2",
        kill_targets=["node2"],
        base_id=unique_id,
    )
    _assert_invariants(outcome)


@pytest.mark.chaos
def test_chaos_random_kill_sequence(compose_up, unique_id):
    """Two random kills across the three layers, seeded for reproducibility."""
    _skip_if_external()
    rng = random.Random(0xBADF00D)
    candidates = ["orchestrator2", "metastore3", "node3"]
    targets = rng.sample(candidates, 2)
    outcome = _run_chaos_scenario(
        label=f"random-{','.join(targets)}",
        kill_targets=targets,
        base_id=unique_id,
        inter_kill_s=5.0,
    )
    _assert_invariants(outcome)


def test_invariant_constants_match_adr_003():
    """Constants in this file must stay in sync with ADR-003."""
    assert FAST_PATH_SLA_S == 0.050
    assert SLOW_PATH_SLA_S == 5.0
    assert LOCK_TTL_S == 30.0
    assert INVARIANT_MAX_LATENCY_S == 30.0


def test_outcome_aggregation_uses_p99_correctly():
    outcome = ScenarioOutcome(label="unit")
    for i, dur in enumerate([0.01, 0.02, 0.03, 0.04, 0.05, 0.5, 1.0, 2.0, 3.0, 5.0]):
        outcome.results.append(
            OpResult(
                op_id=i,
                started_at=0.0,
                duration_s=dur,
                success=True,
                status=200,
            )
        )
    assert outcome.total == 10
    assert outcome.successes == 10
    assert outcome.max_latency_s == 5.0
    assert outcome.p99_latency_s == 3.0
    assert outcome.success_rate == 1.0
    assert statistics.median(r.duration_s for r in outcome.results) == 0.275
