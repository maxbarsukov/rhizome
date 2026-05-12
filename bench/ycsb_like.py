#!/usr/bin/env python3
"""YCSB-like throughput + latency probe for the rhizome gateway.

Workloads: A (50/50 RW), B (5/95 RW), C (100% R). Outputs JSON summary
on stdout; use --raw to dump per-op latencies. Requires the compose
stack from deploy/docker-compose.yml to be up.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

import requests

DEFAULT_GATEWAY = "http://127.0.0.1:8081"

CREATE = "mutation($i: VertexInput!) { createVertex(input: $i) { id } }"
READ = "query($id: Long!) { vertex(id: $id) { id type } }"


@dataclass
class Metrics:
    latencies_ns: list[int] = field(default_factory=list)
    errors: int = 0
    started_at: float = 0.0
    ended_at: float = 0.0
    lock: threading.Lock = field(default_factory=threading.Lock)

    def add(self, ns: int, err: bool) -> None:
        with self.lock:
            self.latencies_ns.append(ns)
            if err:
                self.errors += 1


def _make_session() -> requests.Session:
    # One Session per thread - HTTPConnection reuse would serialize on the socket lock.
    return requests.Session()


def _gql(session: requests.Session, url: str, query: str, vars: dict[str, Any]) -> tuple[bool, dict[str, Any] | None]:
    try:
        resp = session.post(
            f"{url}/graphql",
            json={"query": query, "variables": vars},
            timeout=30,
        )
    except requests.RequestException:
        return False, None
    if resp.status_code != 200:
        return False, None
    body = resp.json()
    if "errors" in body:
        return False, body
    return True, body


def _vinput(i: int) -> dict[str, Any]:
    return {"id": i, "type": "Bench", "properties": []}


def _load(url: str, base_id: int, count: int, workers: int) -> None:
    session_local = threading.local()

    def sess() -> requests.Session:
        if not hasattr(session_local, "s"):
            session_local.s = _make_session()
        return session_local.s

    def insert(i: int) -> None:
        _gql(sess(), url, CREATE, {"i": _vinput(base_id + i)})

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(insert, range(count)))


def _workload_split(name: str) -> float:
    return {"a": 0.5, "b": 0.05, "c": 0.0}[name.lower()]


def _run(
    url: str,
    base_id: int,
    loaded: int,
    ops: int,
    write_ratio: float,
    workers: int,
    seed: int,
) -> Metrics:
    metrics = Metrics()
    write_start = [loaded]
    write_lock = threading.Lock()

    def next_write_id() -> int:
        with write_lock:
            write_start[0] += 1
            return base_id + write_start[0]

    session_local = threading.local()

    def sess() -> requests.Session:
        if not hasattr(session_local, "s"):
            session_local.s = _make_session()
        return session_local.s

    def worker(worker_idx: int) -> None:
        rng = random.Random(seed ^ worker_idx)
        my_ops = ops // workers + (1 if worker_idx < ops % workers else 0)
        for _ in range(my_ops):
            is_write = rng.random() < write_ratio
            t0 = time.perf_counter_ns()
            if is_write:
                ok, _ = _gql(sess(), url, CREATE, {"i": _vinput(next_write_id())})
            else:
                vid = base_id + rng.randrange(loaded) if loaded > 0 else base_id
                ok, _ = _gql(sess(), url, READ, {"id": vid})
            metrics.add(time.perf_counter_ns() - t0, not ok)

    metrics.started_at = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(worker, range(workers)))
    metrics.ended_at = time.perf_counter()
    return metrics


def _summary(metrics: Metrics, workload: str, workers: int) -> dict[str, Any]:
    wall = metrics.ended_at - metrics.started_at
    lat_us = sorted(ns / 1_000 for ns in metrics.latencies_ns)
    n = len(lat_us)

    def pct(p: float) -> float:
        if n == 0:
            return float("nan")
        k = max(0, min(n - 1, int(round(p / 100.0 * (n - 1)))))
        return lat_us[k]

    return {
        "workload": workload,
        "workers": workers,
        "ops_total": n,
        "errors": metrics.errors,
        "wall_seconds": round(wall, 3),
        "throughput_ops_per_s": round(n / wall, 1) if wall > 0 else float("nan"),
        "latency_us": {
            "mean": round(statistics.fmean(lat_us), 1) if lat_us else float("nan"),
            "p50": round(pct(50), 1),
            "p95": round(pct(95), 1),
            "p99": round(pct(99), 1),
            "max": round(lat_us[-1], 1) if lat_us else float("nan"),
        },
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", default=DEFAULT_GATEWAY)
    parser.add_argument(
        "--workload", default="a", choices=["a", "b", "c"], help="A: 50/50 RW, B: 95/5 RW, C: 100% R"
    )
    parser.add_argument("--load", type=int, default=1_000, help="initial insert count")
    parser.add_argument("--ops", type=int, default=5_000, help="operations in run phase")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--base-id", type=int, default=None, help="starting vertex id (default: time-based)")
    parser.add_argument("--raw", type=str, default=None, help="path to write raw per-op latencies (JSON array, microseconds)")
    args = parser.parse_args(argv)

    # Wall-clock id base avoids colliding with prior bench runs.
    base_id = args.base_id if args.base_id is not None else int(time.time() * 1000) << 12

    print(
        f"[ycsb-like] gateway={args.gateway} workload={args.workload} load={args.load} "
        f"ops={args.ops} threads={args.threads} base_id={base_id}",
        file=sys.stderr,
    )

    t = time.perf_counter()
    _load(args.gateway, base_id, args.load, max(1, args.threads))
    print(
        f"[ycsb-like] load phase: {args.load} vertices in {time.perf_counter() - t:.2f}s",
        file=sys.stderr,
    )

    metrics = _run(
        url=args.gateway,
        base_id=base_id,
        loaded=args.load,
        ops=args.ops,
        write_ratio=_workload_split(args.workload),
        workers=max(1, args.threads),
        seed=args.seed,
    )
    summary = _summary(metrics, args.workload, args.threads)
    json.dump(summary, sys.stdout, indent=2)
    sys.stdout.write("\n")

    if args.raw:
        with open(args.raw, "w", encoding="utf-8") as fh:
            json.dump([ns / 1_000 for ns in metrics.latencies_ns], fh)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
