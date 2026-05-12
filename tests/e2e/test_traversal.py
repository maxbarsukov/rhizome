"""BFS traversal through the gateway's `traverse` resolver."""

from __future__ import annotations

import pytest


MUT_VERTEX = "mutation($i: VertexInput!) { createVertex(input: $i) { id } }"
MUT_EDGE = "mutation($i: EdgeInput!) { createEdge(input: $i) { from to } }"
Q_TRAVERSE = """
query($from: Long!, $dir: Direction!, $depth: Int!, $types: [String!]!) {
  traverse(from: $from, direction: $dir, depth: $depth, edgeTypes: $types) {
    id
    type
  }
}
"""


def _v(i: int, ty: str = "Person") -> dict:
    return {"id": i, "type": ty, "properties": []}


def _e(f: int, t: int, ty: str = "KNOWS") -> dict:
    return {"from": f, "to": t, "type": ty, "weight": 1.0, "properties": []}


@pytest.fixture
def small_graph(gateway, unique_id):
    """Build a->b->c, a->c, a-(LIKES)->d."""
    base = unique_id
    a, b, c, d = base, base + 1, base + 2, base + 3
    for vid, ty in [(a, "Person"), (b, "Person"), (c, "Person"), (d, "Doc")]:
        gateway.query(MUT_VERTEX, {"i": _v(vid, ty)})
    gateway.query(MUT_EDGE, {"i": _e(a, b)})
    gateway.query(MUT_EDGE, {"i": _e(b, c)})
    gateway.query(MUT_EDGE, {"i": _e(a, c)})
    gateway.query(MUT_EDGE, {"i": _e(a, d, "LIKES")})
    return a, b, c, d


def test_traverse_depth_1_yields_direct_neighbors(gateway, small_graph):
    a, b, c, d = small_graph
    resp = gateway.query(
        Q_TRAVERSE, {"from": a, "dir": "OUT", "depth": 1, "types": []}
    )
    assert "errors" not in resp, resp
    ids = sorted(v["id"] for v in resp["data"]["traverse"])
    assert ids == sorted([b, c, d])


def test_traverse_depth_2_expands_transitively(gateway, small_graph):
    a, b, c, d = small_graph
    resp = gateway.query(
        Q_TRAVERSE, {"from": a, "dir": "OUT", "depth": 2, "types": []}
    )
    assert "errors" not in resp, resp
    ids = sorted(v["id"] for v in resp["data"]["traverse"])
    # `c` is direct and 2-hop - must appear exactly once.
    assert ids == sorted([b, c, d])
    assert len(ids) == 3


def test_traverse_filters_by_edge_type(gateway, small_graph):
    a, b, c, d = small_graph
    resp = gateway.query(
        Q_TRAVERSE,
        {"from": a, "dir": "OUT", "depth": 2, "types": ["LIKES"]},
    )
    assert "errors" not in resp, resp
    ids = [v["id"] for v in resp["data"]["traverse"]]
    assert ids == [d]


def test_traverse_on_isolated_vertex_is_empty(gateway, unique_id):
    vid = unique_id
    gateway.query(MUT_VERTEX, {"i": _v(vid)})
    resp = gateway.query(
        Q_TRAVERSE, {"from": vid, "dir": "OUT", "depth": 3, "types": []}
    )
    assert "errors" not in resp
    assert resp["data"]["traverse"] == []
