"""End-to-end CRUD through the GraphQL gateway."""

from __future__ import annotations

import pytest


CREATE_VERTEX = """
mutation($input: VertexInput!) {
  createVertex(input: $input) { id type }
}
"""

GET_VERTEX = """
query($id: Long!) {
  vertex(id: $id) { id type }
}
"""

CREATE_EDGE = """
mutation($input: EdgeInput!) {
  createEdge(input: $input) { from to type weight }
}
"""

DELETE_VERTEX = """
mutation($id: Long!, $cascade: Boolean!) {
  deleteVertex(id: $id, cascade: $cascade)
}
"""


def _vertex(id_: int, ty: str = "Person") -> dict:
    return {"id": id_, "type": ty, "properties": []}


def test_create_then_get_vertex_round_trips(gateway, unique_id):
    vid = unique_id
    resp = gateway.query(CREATE_VERTEX, {"input": _vertex(vid)})
    assert "errors" not in resp, resp
    assert resp["data"]["createVertex"] == {"id": vid, "type": "Person"}

    got = gateway.query(GET_VERTEX, {"id": vid})
    assert "errors" not in got, got
    assert got["data"]["vertex"] == {"id": vid, "type": "Person"}


def test_get_absent_vertex_returns_null(gateway, unique_id):
    got = gateway.query(GET_VERTEX, {"id": unique_id})
    assert "errors" not in got, got
    assert got["data"]["vertex"] is None


def test_create_edge_links_two_vertices(gateway, unique_id):
    src, dst = unique_id, unique_id + 1
    for vid in (src, dst):
        gateway.query(CREATE_VERTEX, {"input": _vertex(vid)})

    resp = gateway.query(
        CREATE_EDGE,
        {
            "input": {
                "from": src,
                "to": dst,
                "type": "KNOWS",
                "weight": 0.75,
                "properties": [],
            }
        },
    )
    assert "errors" not in resp, resp
    edge = resp["data"]["createEdge"]
    assert edge == {"from": src, "to": dst, "type": "KNOWS", "weight": 0.75}


def test_delete_vertex_cascade_removes_from_reads(gateway, unique_id):
    vid = unique_id
    gateway.query(CREATE_VERTEX, {"input": _vertex(vid)})

    del_resp = gateway.query(DELETE_VERTEX, {"id": vid, "cascade": True})
    assert "errors" not in del_resp, del_resp
    assert del_resp["data"]["deleteVertex"] is True

    got = gateway.query(GET_VERTEX, {"id": vid})
    assert got["data"]["vertex"] is None


def test_create_vertex_is_read_your_write(gateway, unique_id):
    vid = unique_id
    gateway.query(CREATE_VERTEX, {"input": _vertex(vid, "Doc")})
    got = gateway.query(GET_VERTEX, {"id": vid})
    assert got["data"]["vertex"] == {"id": vid, "type": "Doc"}


def test_create_vertex_rejects_missing_id(gateway):
    resp = gateway.post(
        """
        mutation { createVertex(input: { type: "Person" }) { id } }
        """
    )
    assert resp.status_code == 400 or (
        resp.status_code == 200 and resp.json().get("errors")
    )
