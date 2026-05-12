"""Cursor pagination snapshot pinning under concurrent writes."""

from __future__ import annotations

import pytest
import requests


MUT_VERTEX = "mutation($i: VertexInput!) { createVertex(input: $i) { id } }"
MUT_EDGE = "mutation($i: EdgeInput!) { createEdge(input: $i) { from to } }"
Q_PAGE = """
query($from: Long!, $limit: Int!, $token: String) {
  traversePaginated(
    from: $from
    direction: OUT
    depth: 1
    edgeTypes: []
    limit: $limit
    pageToken: $token
  ) {
    vertices { id }
    nextPageToken
  }
}
"""


def _v(i: int, ty: str = "Person") -> dict:
    return {"id": i, "type": ty, "properties": []}


def _e(f: int, t: int, ty: str = "KNOWS") -> dict:
    return {"from": f, "to": t, "type": ty, "weight": 1.0, "properties": []}


def _commit_or_fail(gateway, mutation: str, variables: dict) -> dict:
    # Guard against silent GraphQL-level errors that would vacuously satisfy
    # the snapshot-pinning assertion (no concurrent edge to defend against).
    resp = gateway.query(mutation, variables)
    assert "errors" not in resp, (
        f"mutation failed: variables={variables} resp={resp}"
    )
    return resp["data"]


def _page(gateway, root: int, limit: int, token: str | None) -> tuple[list[int], str]:
    resp = gateway.query(
        Q_PAGE,
        {"from": root, "limit": limit, "token": token or ""},
    )
    assert "errors" not in resp, resp
    page = resp["data"]["traversePaginated"]
    ids = [v["id"] for v in page["vertices"]]
    return ids, page["nextPageToken"]


# 10 initial neighbors + page_limit=3 -> 4 pages correct. 20 = broken cursor.
MAX_PAGES_GUARD = 20


def test_pagination_snapshot_isolation_under_concurrent_writes(gateway, unique_id):
    """Edges committed between pages must not appear in the rest of the walk."""
    base = unique_id
    initial_count = 10
    page_limit = 3
    root = base
    # Concurrent-write targets sort BEFORE initial ids in `(et, peer)` order,
    # so a broken snapshot pin surfaces as a page-2 duplicate, not just last-page leak.
    concurrent_ids = [base + 1 + i for i in range(initial_count)]
    initial_ids = [base + 1_000 + i for i in range(initial_count)]

    _commit_or_fail(gateway, MUT_VERTEX, {"i": _v(root)})
    for vid in initial_ids:
        _commit_or_fail(gateway, MUT_VERTEX, {"i": _v(vid)})
    for vid in initial_ids:
        _commit_or_fail(gateway, MUT_EDGE, {"i": _e(root, vid)})

    for vid in concurrent_ids:
        _commit_or_fail(gateway, MUT_VERTEX, {"i": _v(vid)})

    walked: list[int] = []
    token: str | None = None
    page_idx = 0
    while True:
        ids, next_token = _page(gateway, root, page_limit, token)
        page_idx += 1

        assert page_idx <= MAX_PAGES_GUARD, (
            f"resolver returned {page_idx} pages - either the cursor "
            f"is being ignored (infinite loop) or snapshot pinning is "
            f"broken and concurrent vertices keep extending the walk. "
            f"walked so far: {walked}"
        )
        assert len(ids) <= page_limit, (
            f"page {page_idx}: server returned {len(ids)} > limit {page_limit}"
        )
        leaked = [v for v in ids if v in concurrent_ids]
        assert not leaked, (
            f"page {page_idx}: concurrently-added vertices {leaked} "
            f"appeared in the snapshot - snapshot pinning is broken"
        )
        unknown = [v for v in ids if v not in initial_ids]
        assert not unknown, (
            f"page {page_idx}: unknown vertices {unknown} - resolver returned unseeded data"
        )

        walked.extend(ids)

        if next_token:
            new_target = concurrent_ids[page_idx - 1]
            _commit_or_fail(gateway, MUT_EDGE, {"i": _e(root, new_target)})

        if not next_token:
            break
        token = next_token

    # All initial neighbors visited exactly once; nothing else.
    assert sorted(walked) == sorted(initial_ids), (
        f"walk did not match the snapshot: walked={sorted(walked)}, "
        f"expected={sorted(initial_ids)}"
    )
    assert len(walked) == len(set(walked)), (
        f"duplicates in walk: {walked} - snapshot pin is broken"
    )

    # Sanity: concurrent writes really committed (otherwise the snapshot
    # assertion above passes vacuously). At 'now', the union is visible.
    Q_TRAVERSE = (
        "query($from: Long!) { "
        "  traverse(from: $from, direction: OUT, depth: 1, edgeTypes: []) { id } "
        "}"
    )
    resp = gateway.query(Q_TRAVERSE, {"from": root})
    assert "errors" not in resp, resp
    seen_now = {v["id"] for v in resp["data"]["traverse"]}
    expected_now = set(initial_ids) | set(concurrent_ids[: page_idx - 1])
    assert expected_now <= seen_now, (
        f"infrastructure check failed: expected at least {expected_now}, saw {seen_now}"
    )


def test_pagination_replay_with_same_cursor_is_deterministic(gateway, unique_id):
    """Re-feeding the same cursor visits the same suffix."""
    base = unique_id
    n = 8
    root = base
    targets = [base + 1 + i for i in range(n)]

    gateway.query(MUT_VERTEX, {"i": _v(root)})
    for vid in targets:
        gateway.query(MUT_VERTEX, {"i": _v(vid)})
        gateway.query(MUT_EDGE, {"i": _e(root, vid)})

    page_limit = 3
    page1_ids, mid_token = _page(gateway, root, page_limit, None)
    assert mid_token, "mid-walk token must be non-empty"

    page2_a, _ = _page(gateway, root, page_limit, mid_token)
    page2_b, _ = _page(gateway, root, page_limit, mid_token)
    assert page2_a == page2_b, (
        f"cursor replay diverged: first={page2_a}, second={page2_b}"
    )
    assert not (set(page1_ids) & set(page2_a)), (
        f"page 2 leaked page-1 ids: page1={page1_ids}, page2={page2_a}"
    )


def test_pagination_empty_for_isolated_vertex(gateway, unique_id):
    vid = unique_id
    gateway.query(MUT_VERTEX, {"i": _v(vid)})
    ids, next_token = _page(gateway, vid, limit=10, token=None)
    assert ids == []
    assert next_token == "", (
        f"empty walk must have empty token, got {next_token!r}"
    )


@pytest.mark.parametrize("bad_limit", [0, -1, -100])
def test_pagination_rejects_non_positive_limit(gateway, unique_id, bad_limit):
    # Gateway convention: resolver-level validation errors map to HTTP 400.
    vid = unique_id
    _commit_or_fail(gateway, MUT_VERTEX, {"i": _v(vid)})
    with pytest.raises(requests.HTTPError) as exc_info:
        gateway.query(
            Q_PAGE,
            {"from": vid, "limit": bad_limit, "token": ""},
        )
    assert exc_info.value.response.status_code == 400, (
        f"limit={bad_limit} must surface as HTTP 400, got "
        f"{exc_info.value.response.status_code}"
    )
