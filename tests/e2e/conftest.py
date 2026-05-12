"""Shared pytest fixtures for the E2E suite.

Drives the deploy/docker-compose.yml stack and speaks GraphQL over HTTP
to the gateway. Env knobs: RHIZOME_E2E_EXTERNAL=1 (stack managed
externally), RHIZOME_E2E_SKIP_BUILD=1 (skip image rebuild),
RHIZOME_E2E_KEEP=1 (don't teardown), RHIZOME_E2E_CHAOS=1 (run chaos
suite).
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

import pytest
import requests


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "chaos: long-running container kill/restart scenarios (opt-in via RHIZOME_E2E_CHAOS=1)",
    )


def pytest_collection_modifyitems(config, items):
    # Skip chaos at collection time, before the session compose_up fixture spins up.
    if os.environ.get("RHIZOME_E2E_CHAOS") == "1":
        return
    skip_chaos = pytest.mark.skip(
        reason="chaos suite is opt-in (set RHIZOME_E2E_CHAOS=1)"
    )
    for item in items:
        if "chaos" in item.keywords:
            item.add_marker(skip_chaos)


REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = REPO_ROOT / "deploy" / "docker-compose.yml"
GATEWAY_URL = os.environ.get("RHIZOME_E2E_GATEWAY", "http://127.0.0.1:8081")
ETCD_URL = os.environ.get("RHIZOME_E2E_ETCD", "http://127.0.0.1:2379")
ORCHESTRATOR_URL = os.environ.get(
    "RHIZOME_E2E_ORCHESTRATOR", "http://127.0.0.1:8080"
)
UP_TIMEOUT_SECONDS = int(os.environ.get("RHIZOME_E2E_UP_TIMEOUT", "900"))


def _compose(*args: str, check: bool = True, **kwargs: Any) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose", "-f", str(COMPOSE_FILE), *args]
    return subprocess.run(
        cmd,
        check=check,
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
        timeout=UP_TIMEOUT_SECONDS,
        **kwargs,
    )


@dataclass
class GatewayClient:
    """Minimal GraphQL-over-HTTP client. GraphQL errors are returned in
    the `errors` field, not raised - tests assert on them directly."""

    url: str
    headers: dict[str, str]

    def post(self, query: str, variables: dict[str, Any] | None = None) -> requests.Response:
        body = {"query": query, "variables": variables or {}}
        return requests.post(
            f"{self.url}/graphql",
            data=json.dumps(body),
            headers={"Content-Type": "application/json", **self.headers},
            timeout=30,
        )

    def query(
        self, query: str, variables: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        resp = self.post(query, variables)
        resp.raise_for_status()
        return resp.json()


@pytest.fixture(scope="session")
def compose_up() -> Iterator[None]:
    """Bring the full stack up once per session and tear it down at exit."""
    if os.environ.get("RHIZOME_E2E_EXTERNAL") == "1":
        _wait_for_health()
        yield
        return

    skip_build = os.environ.get("RHIZOME_E2E_SKIP_BUILD") == "1"
    up_args = ["up", "-d", "--wait"]
    if not skip_build:
        up_args.insert(1, "--build")
    try:
        _compose(*up_args)
        _wait_for_health()
        yield
    finally:
        if os.environ.get("RHIZOME_E2E_KEEP") != "1":
            _compose("down", "-v", check=False)


def _wait_for_health() -> None:
    deadline = time.time() + 60
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            r = requests.get(f"{GATEWAY_URL}/ready", timeout=2)
            if r.status_code == 200:
                return
        except requests.RequestException as e:
            last_err = e
        time.sleep(1)
    raise RuntimeError(f"gateway /ready never came up: {last_err}")


@pytest.fixture
def gateway(compose_up) -> GatewayClient:
    return GatewayClient(url=GATEWAY_URL, headers={})


@pytest.fixture
def fresh_gateway(compose_up) -> Iterator[GatewayClient]:
    """Tear down volumes and bring the stack back up - opt in only when
    test isolation is strictly required."""
    if os.environ.get("RHIZOME_E2E_EXTERNAL") == "1":
        pytest.skip("fresh_gateway requires stack lifecycle; EXTERNAL mode won't reset it")

    _compose("down", "-v", check=False)
    _compose("up", "-d", "--wait")
    _wait_for_health()
    yield GatewayClient(url=GATEWAY_URL, headers={})


@pytest.fixture
def unique_id(request) -> int:
    """Monotonic vertex id for tests that share cluster state across the session."""
    counter = getattr(request.node, "_rhizome_uid_counter", 0)
    request.node._rhizome_uid_counter = counter + 1
    base = int(time.time() * 1_000) & 0x000F_FFFF_FFFF_FFFF
    return (base << 8) | (counter & 0xFF)
