"""Isolation level E2E tests via the GraphQL transaction surface."""

from __future__ import annotations

import pytest


BEGIN_TX = """
mutation($iso: IsolationLevel) {
  beginTransaction(isolation: $iso) {
    txId
    startTs { physical logical }
  }
}
"""

COMMIT_TX = """
mutation($tx: TxHandleInput!) {
  commitTransaction(tx: $tx) { physical logical }
}
"""

ABORT_TX = """
mutation($tx: TxHandleInput!) {
  abortTransaction(tx: $tx)
}
"""

CREATE_VERTEX_TX = """
mutation($i: VertexInput!, $tx: TxHandleInput) {
  createVertex(input: $i, tx: $tx) { id type }
}
"""

GET_VERTEX_TX = """
query($id: Long!, $tx: TxHandleInput) {
  vertex(id: $id, tx: $tx) { id type properties { name value { stringValue } } }
}
"""

DELETE_VERTEX_TX = """
mutation($id: Long!, $tx: TxHandleInput) {
  deleteVertex(id: $id, cascade: true, tx: $tx)
}
"""


def _vertex(vid: int, ty: str, props: list | None = None) -> dict:
    return {"id": vid, "type": ty, "properties": props or []}


def _prop(name: str, val: str) -> dict:
    return {"name": name, "value": {"stringValue": val}}


def _begin(gw, isolation: str | None = None) -> dict:
    resp = gw.query(BEGIN_TX, {"iso": isolation})
    assert "errors" not in resp, resp
    h = resp["data"]["beginTransaction"]
    return {
        "txId": h["txId"],
        "startTsPhysical": h["startTs"]["physical"],
        "startTsLogical": h["startTs"]["logical"],
    }


def _commit_or_fail(gw, tx: dict) -> dict:
    resp = gw.query(COMMIT_TX, {"tx": tx})
    if "errors" in resp:
        raise AssertionError(f"commit failed: {resp['errors']}")
    return resp["data"]["commitTransaction"]


def _abort(gw, tx: dict) -> None:
    gw.post(ABORT_TX, {"tx": tx})


def test_snapshot_isolation_pins_reader_to_start_ts(gateway, unique_id):
    """Reader opened before writer's commit must NOT see writer's update."""
    vid = unique_id

    setup = _begin(gateway, "SNAPSHOT")
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(vid, "before"), "tx": setup})
    _commit_or_fail(gateway, setup)

    reader = _begin(gateway, "SNAPSHOT")

    writer = _begin(gateway, "SNAPSHOT")
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(vid, "after"), "tx": writer})
    _commit_or_fail(gateway, writer)

    seen = gateway.query(GET_VERTEX_TX, {"id": vid, "tx": reader})
    assert "errors" not in seen, seen
    assert seen["data"]["vertex"]["type"] == "before", (
        f"snapshot isolation violated - reader saw post-snapshot write "
        f"({seen['data']['vertex']['type']!r})"
    )

    fresh = _begin(gateway, "SNAPSHOT")
    seen2 = gateway.query(GET_VERTEX_TX, {"id": vid, "tx": fresh})
    assert seen2["data"]["vertex"]["type"] == "after"

    _abort(gateway, reader)
    _abort(gateway, fresh)


def test_read_your_writes_inside_a_single_tx(gateway, unique_id):
    """Buffered write is visible to its own tx; invisible to concurrent txs."""
    vid = unique_id
    tx = _begin(gateway, "SNAPSHOT")
    concurrent = _begin(gateway, "SNAPSHOT")

    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(vid, "self"), "tx": tx})

    own = gateway.query(GET_VERTEX_TX, {"id": vid, "tx": tx})
    assert own["data"]["vertex"] is not None, "RYW: own tx must see its own write"
    assert own["data"]["vertex"]["type"] == "self"

    seen = gateway.query(GET_VERTEX_TX, {"id": vid, "tx": concurrent})
    assert seen["data"]["vertex"] is None, (
        "isolation violated - concurrent tx saw uncommitted buffered write"
    )

    _commit_or_fail(gateway, tx)
    _abort(gateway, concurrent)


def test_serializable_pivot_aborts_one_of_write_skew_pair(gateway, unique_id):
    """SSI write-skew: tx1 reads A, writes B; tx2 reads B, writes A. At most one commits."""
    vid_a, vid_b = unique_id, unique_id + 1

    setup = _begin(gateway, "SNAPSHOT")
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(vid_a, "Account"), "tx": setup})
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(vid_b, "Account"), "tx": setup})
    _commit_or_fail(gateway, setup)

    tx1 = _begin(gateway, "SERIALIZABLE")
    tx2 = _begin(gateway, "SERIALIZABLE")

    a1 = gateway.query(GET_VERTEX_TX, {"id": vid_a, "tx": tx1})
    assert a1["data"]["vertex"] is not None
    b2 = gateway.query(GET_VERTEX_TX, {"id": vid_b, "tx": tx2})
    assert b2["data"]["vertex"] is not None

    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(vid_b, "ByT1"), "tx": tx1})
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(vid_a, "ByT2"), "tx": tx2})

    first_ok = False
    second_aborted = False
    try:
        _commit_or_fail(gateway, tx1)
        first_ok = True
    except AssertionError:
        pass
    try:
        _commit_or_fail(gateway, tx2)
    except AssertionError as e:
        second_aborted = True
        assert "Aborted" in str(e) or "SerializationFailure" in str(e) or "abort" in str(e).lower(), (
            f"abort error did not mention SSI failure: {e}"
        )

    if first_ok:
        assert second_aborted, "SSI did not detect write-skew - both txs committed"


@pytest.mark.skip(reason="Requires multi-shard topology to seed a cross-shard primary lock.")
def test_lock_aware_pending_surfaces_writeconflict(gateway, unique_id):
    """A tx-bound read encountering a remote-shard primary lock must
    surface WriteConflict rather than return a stale snapshot."""
