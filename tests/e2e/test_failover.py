"""Raft leader failover survives a single-node kill."""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path
from typing import Iterator

import pytest
import requests

from conftest import COMPOSE_FILE, GATEWAY_URL, REPO_ROOT, _wait_for_health


MUT_VERTEX = "mutation($i: VertexInput!) { createVertex(input: $i) { id } }"
GET_VERTEX = "query($id: Long!) { vertex(id: $id) { id type } }"


def _v(i: int) -> dict:
    return {"id": i, "type": "Person", "properties": []}


def _compose_cmd(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_FILE), *args],
        cwd=REPO_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )


@pytest.fixture
def killed_node1(compose_up) -> Iterator[None]:
    if os.environ.get("RHIZOME_E2E_EXTERNAL") == "1":
        pytest.skip("failover test stops/starts containers; EXTERNAL mode forbids it")
    _compose_cmd("stop", "node1")
    try:
        yield
    finally:
        _compose_cmd("start", "node1")
        _wait_for_health()
        time.sleep(2)


def _create_with_retries(gateway_client, vid: int, budget_s: float = 30.0) -> bool:
    # Gateway returns 503 until shard router picks up the newly elected leader.
    deadline = time.time() + budget_s
    while time.time() < deadline:
        resp = gateway_client.post(MUT_VERTEX, {"i": _v(vid)})
        if resp.status_code == 200 and "errors" not in resp.json():
            return True
        time.sleep(0.5)
    return False


def test_cluster_recovers_and_accepts_writes_after_leader_kill(
    gateway, unique_id, killed_node1
):
    vid = unique_id
    assert _create_with_retries(gateway, vid), (
        "gateway never started accepting writes after node1 was killed"
    )
    got = gateway.query(GET_VERTEX, {"id": vid})
    assert "errors" not in got, got
    assert got["data"]["vertex"] == {"id": vid, "type": "Person"}


def test_prior_writes_are_still_readable_after_failover(gateway, unique_id, killed_node1):
    vid = unique_id + 1000
    assert _create_with_retries(gateway, vid)
    got = gateway.query(GET_VERTEX, {"id": vid})
    assert got["data"]["vertex"]["id"] == vid
