"""Read-your-write, monotonic reads, and cross-shard visibility smoke tests."""

from __future__ import annotations

import pytest


CREATE = "mutation($i: VertexInput!) { createVertex(input: $i) { id } }"
READ = "query($id: Long!) { vertex(id: $id) { id type } }"


def _v(i: int, ty: str = "Tag") -> dict:
    return {"id": i, "type": ty, "properties": []}


def test_read_your_write_is_immediate(gateway, unique_id):
    vid = unique_id
    gateway.query(CREATE, {"i": _v(vid)})
    got = gateway.query(READ, {"id": vid})
    assert got["data"]["vertex"] == {"id": vid, "type": "Tag"}


def test_rapid_sequential_writes_are_all_visible(gateway, unique_id):
    vids = [unique_id + i for i in range(20)]
    for i in vids:
        resp = gateway.query(CREATE, {"i": _v(i)})
        assert "errors" not in resp, resp

    missing = []
    for i in vids:
        got = gateway.query(READ, {"id": i})
        if got["data"]["vertex"] is None:
            missing.append(i)
    assert missing == [], f"vertices missing after create: {missing}"


def test_writes_across_shards_are_all_readable(gateway, unique_id):
    """Shard count=4: ids N..N+3 hash to distinct shards, touching every raft group."""
    base = unique_id
    ids = [base + i for i in range(4)]
    for i in ids:
        gateway.query(CREATE, {"i": _v(i)})

    for i in ids:
        got = gateway.query(READ, {"id": i})
        assert got["data"]["vertex"] is not None, f"vertex {i} not visible"


def test_no_phantom_reads_for_deleted_vertex(gateway, unique_id):
    vid = unique_id
    gateway.query(CREATE, {"i": _v(vid)})
    gateway.query(
        "mutation($id: Long!) { deleteVertex(id: $id, cascade: true) }", {"id": vid}
    )
    got = gateway.query(READ, {"id": vid})
    assert got["data"]["vertex"] is None
