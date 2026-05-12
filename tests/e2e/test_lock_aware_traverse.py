"""Tx-bound traverse must feed the read-set into the SSI conflict graph."""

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

COMMIT_TX = "mutation($tx: TxHandleInput!) { commitTransaction(tx: $tx) { physical logical } }"
ABORT_TX = "mutation($tx: TxHandleInput!) { abortTransaction(tx: $tx) }"

CREATE_VERTEX_TX = """
mutation($i: VertexInput!, $tx: TxHandleInput) {
  createVertex(input: $i, tx: $tx) { id }
}
"""

CREATE_EDGE_TX = """
mutation($e: EdgeInput!, $tx: TxHandleInput) {
  createEdge(input: $e, tx: $tx) { from to type }
}
"""

GET_VERTEX_TX = """
query($id: Long!, $tx: TxHandleInput) {
  vertex(id: $id, tx: $tx) { id type }
}
"""

TRAVERSE_TX = """
query($from: Long!, $depth: Int!, $tx: TxHandleInput) {
  traverse(from: $from, direction: OUT, depth: $depth, tx: $tx) { id type }
}
"""


def _vertex(vid: int, ty: str) -> dict:
    return {"id": vid, "type": ty, "properties": []}


def _edge(from_id: int, to_id: int, ty: str = "KNOWS") -> dict:
    return {"from": from_id, "to": to_id, "type": ty, "weight": 1.0, "properties": []}


def _begin(gw, isolation: str = "SNAPSHOT") -> dict:
    h = gw.query(BEGIN_TX, {"iso": isolation})["data"]["beginTransaction"]
    return {
        "txId": h["txId"],
        "startTsPhysical": h["startTs"]["physical"],
        "startTsLogical": h["startTs"]["logical"],
    }


def _commit_or_fail(gw, tx: dict) -> None:
    resp = gw.query(COMMIT_TX, {"tx": tx})
    if "errors" in resp:
        raise AssertionError(f"commit failed: {resp['errors']}")


def _seed_chain(gw, root: int, length: int) -> list[int]:
    setup = _begin(gw)
    ids = [root + i for i in range(length)]
    for vid in ids:
        gw.query(CREATE_VERTEX_TX, {"i": _vertex(vid, "Person"), "tx": setup})
    for i in range(length - 1):
        gw.query(CREATE_EDGE_TX, {"e": _edge(ids[i], ids[i + 1]), "tx": setup})
    _commit_or_fail(gw, setup)
    return ids


def test_serializable_traverse_records_read_set_and_detects_write_skew(gateway, unique_id):
    """SSI write-skew through a traversal: pivot rule must abort >=1."""
    root = unique_id
    chain = _seed_chain(gateway, root, length=5)
    sibling = root + 100

    setup_sib = _begin(gateway)
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(sibling, "Sibling"), "tx": setup_sib})
    _commit_or_fail(gateway, setup_sib)

    tx1 = _begin(gateway, "SERIALIZABLE")
    tx2 = _begin(gateway, "SERIALIZABLE")

    # Symmetric: tx1 traverses chain then writes sibling; tx2 reads sibling
    # then writes a chain vertex. Both rw-edge directions must be present
    # for the pivot rule to fire.
    walked = gateway.query(TRAVERSE_TX, {"from": chain[0], "depth": 4, "tx": tx1})
    assert "errors" not in walked, walked
    visited_ids = sorted(v["id"] for v in walked["data"]["traverse"])
    assert chain[2] in visited_ids, (
        f"traversal should have visited chain[2]={chain[2]}; got {visited_ids}"
    )
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(sibling, "ByT1"), "tx": tx1})

    sib_read = gateway.query(GET_VERTEX_TX, {"id": sibling, "tx": tx2})
    assert "errors" not in sib_read, sib_read
    gateway.query(CREATE_VERTEX_TX, {"i": _vertex(chain[2], "ByT2"), "tx": tx2})

    # SSI invariant: not both can commit. Both-aborted is acceptable
    # (Cahill's pivot rule may conservatively abort both pivots).
    ok_count = 0
    abort_count = 0
    for tx_label, tx in (("tx1", tx1), ("tx2", tx2)):
        resp = gateway.post(COMMIT_TX, {"tx": tx}).json()
        if "errors" in resp:
            msg = " ".join(str(e.get("message", "")) for e in resp["errors"]).lower()
            assert any(tag in msg for tag in ("aborted", "serial", "conflict")), (
                f"{tx_label} aborted with non-SSI error: {resp}"
            )
            abort_count += 1
        else:
            ok_count += 1
    assert ok_count < 2 and abort_count >= 1, (
        f"SSI write-skew through traversal undetected: ok={ok_count} aborted={abort_count}."
    )


def test_serializable_long_traversal_does_not_hang(gateway, unique_id):
    """Capacity smoke: 1k-vertex chain under Serializable must not hang or OOM."""
    root = unique_id
    chain_len = 1_000
    chain = _seed_chain(gateway, root, length=chain_len)

    tx = _begin(gateway, "SERIALIZABLE")
    walked = gateway.query(TRAVERSE_TX, {"from": chain[0], "depth": chain_len, "tx": tx})
    assert "errors" not in walked, walked
    # Server-side hard cap is 1000, so length is roughly chain_len-1.
    visited = walked["data"]["traverse"]
    assert len(visited) >= chain_len // 2, (
        f"traversal returned far fewer vertices than expected: {len(visited)} of {chain_len}"
    )
    _commit_or_fail(gateway, tx)
