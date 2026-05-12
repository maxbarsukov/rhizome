"""JWT auth enforcement at the gateway. Recreates the gateway with
RHIZOME_JWT_SECRET, runs token/no-token requests, restores the
auth-off default at teardown."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Iterator

import jwt
import pytest
import requests

from conftest import GATEWAY_URL, COMPOSE_FILE, REPO_ROOT, _wait_for_health


SECRET = "e2e-jwt-secret-0123456789abcdef"
ISSUER = "rhizome-e2e"


def _recreate_gateway(env: dict[str, str]) -> None:
    # --no-deps avoids restarting the rest of the stack just to flip env on the gateway.
    merged = {**os.environ, **env}
    subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            str(COMPOSE_FILE),
            "up",
            "-d",
            "--no-deps",
            "--force-recreate",
            "gateway",
        ],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        env=merged,
    )
    _wait_for_health()


@pytest.fixture(scope="module")
def auth_gateway(compose_up) -> Iterator[None]:
    if os.environ.get("RHIZOME_E2E_EXTERNAL") == "1":
        pytest.skip("auth tests need to recreate gateway container; EXTERNAL forbids it")
    _recreate_gateway({"RHIZOME_JWT_SECRET": SECRET, "RHIZOME_JWT_ISSUER": ISSUER})
    try:
        yield
    finally:
        _recreate_gateway({"RHIZOME_JWT_SECRET": "", "RHIZOME_JWT_ISSUER": ""})


def _graphql(headers: dict[str, str]) -> requests.Response:
    return requests.post(
        f"{GATEWAY_URL}/graphql",
        json={"query": "{ vertex(id: 1) { id } }"},
        headers={"Content-Type": "application/json", **headers},
        timeout=10,
    )


def test_missing_token_yields_401(auth_gateway):
    resp = _graphql({})
    assert resp.status_code == 401, resp.text


def test_bogus_token_yields_401(auth_gateway):
    resp = _graphql({"Authorization": "Bearer not-a-real-jwt"})
    assert resp.status_code == 401


def test_token_signed_with_wrong_secret_yields_401(auth_gateway):
    tok = jwt.encode({"sub": "alice"}, "wrong-secret", algorithm="HS256")
    resp = _graphql({"Authorization": f"Bearer {tok}"})
    assert resp.status_code == 401


def test_valid_token_is_accepted(auth_gateway):
    tok = jwt.encode({"sub": "alice", "iss": ISSUER}, SECRET, algorithm="HS256")
    resp = _graphql({"Authorization": f"Bearer {tok}"})
    assert resp.status_code == 200, resp.text
    assert "errors" not in resp.json()


def test_token_missing_sub_is_rejected(auth_gateway):
    tok = jwt.encode({"iss": ISSUER}, SECRET, algorithm="HS256")
    resp = _graphql({"Authorization": f"Bearer {tok}"})
    assert resp.status_code == 401
