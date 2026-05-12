#!/usr/bin/env python3
"""Smoke check that ycsb_like.py is hitting a working gateway end-to-end.

Writes N vertices, reads them back, verifies an unseeded id resolves to null.
Exits 0/1 with a one-line summary.
"""

from __future__ import annotations

import argparse
import sys
import time
from typing import Any

import requests

DEFAULT_GATEWAY = "http://127.0.0.1:8081"

CREATE = "mutation($i: VertexInput!) { createVertex(input: $i) { id type } }"
READ = "query($id: Long!) { vertex(id: $id) { id type } }"


def _gql(session: requests.Session, url: str, query: str, variables: dict[str, Any]) -> dict[str, Any]:
    resp = session.post(
        f"{url}/graphql",
        json={"query": query, "variables": variables},
        timeout=30,
    )
    resp.raise_for_status()
    body = resp.json()
    if "errors" in body:
        raise RuntimeError(f"GraphQL errors: {body['errors']}")
    return body["data"]


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", default=DEFAULT_GATEWAY)
    parser.add_argument("--count", type=int, default=20,
                        help="number of vertices to write+read (default 20)")
    args = parser.parse_args(argv)

    session = requests.Session()
    base_id = int(time.time() * 1000) << 12
    ids = list(range(base_id, base_id + args.count))

    t0 = time.perf_counter()
    for i in ids:
        data = _gql(session, args.gateway, CREATE,
                    {"i": {"id": i, "type": "VerifyBench", "properties": []}})
        got = data["createVertex"]
        if got["id"] != i or got["type"] != "VerifyBench":
            print(f"FAIL: createVertex roundtrip: sent id={i}, got {got}")
            return 1
    write_ms = (time.perf_counter() - t0) * 1000

    t0 = time.perf_counter()
    missing: list[int] = []
    wrong_type: list[int] = []
    for i in ids:
        data = _gql(session, args.gateway, READ, {"id": i})
        vtx = data.get("vertex")
        if vtx is None:
            missing.append(i)
            continue
        if vtx["type"] != "VerifyBench":
            wrong_type.append(i)
    read_ms = (time.perf_counter() - t0) * 1000

    if missing:
        print(f"FAIL: {len(missing)}/{args.count} vertices missing on read (first: {missing[:3]})")
        return 1
    if wrong_type:
        print(f"FAIL: {len(wrong_type)} vertices had wrong type (first: {wrong_type[:3]})")
        return 1

    # 3. Negative control: an id we never wrote must come back null.
    sentinel_id = base_id + args.count + 999_999
    data = _gql(session, args.gateway, READ, {"id": sentinel_id})
    if data.get("vertex") is not None:
        print(f"FAIL: gateway returned a vertex for unseeded id {sentinel_id}: {data['vertex']}")
        return 1

    print(
        f"OK: wrote {args.count} vertices in {write_ms:.1f}ms, "
        f"read back {args.count}/{args.count} in {read_ms:.1f}ms, "
        f"unseeded id={sentinel_id} correctly absent"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
