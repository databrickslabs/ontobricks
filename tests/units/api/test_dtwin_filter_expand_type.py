"""Explorer per-type cap routes (#331): ``/dtwin/sync/filter`` expand and ``expand-type``."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from shared.fastapi.main import app

pytestmark = pytest.mark.unit

SEED = "http://ex/study"
MILESTONE = "http://ex/Milestone"
BELONGS = "http://ex/belongsTo"
GROUP = {"seed_uri": SEED, "entity_type": MILESTONE, "predicate": BELONGS}


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def store(monkeypatch):
    from api.routers.internal import dtwin

    sql_store = MagicMock(
        spec=[
            "expand_and_fetch_subgraph",
            "typed_neighbors_page",
            "get_triples_for_subjects",
        ]
    )
    sql_store.query_tables = []

    def query_table(domain, settings, store_, **kwargs):
        sql_store.query_tables.append(kwargs)
        return "cat.sch.graph"

    monkeypatch.setattr(dtwin, "get_domain", lambda _sm: MagicMock())
    monkeypatch.setattr(
        dtwin, "_require_graph_store", lambda domain, settings: sql_store
    )
    monkeypatch.setattr(dtwin, "_graph_query_table", query_table)
    monkeypatch.setattr(
        "back.core.graphdb.search_cache.apply_search_cache_to_store",
        lambda *a, **k: None,
    )
    return sql_store


def test_expand_type_returns_the_next_page(client, store):
    store.typed_neighbors_page.return_value = {
        "members": ["http://ex/m20"],
        "total": 21,
    }
    store.get_triples_for_subjects.return_value = [
        {"subject": "http://ex/m20", "predicate": BELONGS, "object": SEED}
    ]

    resp = client.post(
        "/dtwin/sync/filter/expand-type",
        json={**GROUP, "direction": "in", "offset": 20, "simulation_id": "sim1"},
    )

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert [body[k] for k in ("count", "total", "next_offset", "has_more")] == [
        1,
        21,
        21,
        False,
    ]
    # Limit defaults to the per-type cap default.
    store.typed_neighbors_page.assert_called_once_with(
        "cat.sch.graph", SEED, MILESTONE, BELONGS, "in", 20, 20
    )
    assert store.query_tables == [{"include_inferred": True, "simulation_id": "sim1"}]


@pytest.mark.parametrize(
    "body",
    [
        {"entity_type": MILESTONE, "predicate": BELONGS},
        {**GROUP, "direction": "both"},
        {**GROUP, "offset": "x"},
    ],
)
def test_expand_type_rejects_bad_input(client, store, body):
    resp = client.post("/dtwin/sync/filter/expand-type", json=body)
    assert resp.status_code == 400
    store.typed_neighbors_page.assert_not_called()


def test_expand_type_on_a_missing_graph_is_not_found(client, store):
    store.typed_neighbors_page.side_effect = RuntimeError(
        "table cat.sch.graph does not exist"
    )
    resp = client.post("/dtwin/sync/filter/expand-type", json=GROUP)
    assert resp.status_code == 404


@pytest.mark.parametrize(
    "sent,forwarded", [(None, None), (0, None), ("50", 50), (5000, 1000)]
)
def test_expand_forwards_the_clamped_cap_only_when_sent(client, store, sent, forwarded):
    store.expand_and_fetch_subgraph.return_value = {
        "results": [],
        "count": 0,
        "expanded_count": 1,
        "capped": False,
        "timeout_capped": False,
    }
    body = {"phase": "expand", "selected_uris": [SEED]}
    if sent is not None:
        body["per_type_cap"] = sent

    resp = client.post("/dtwin/sync/filter", json=body)

    assert resp.status_code == 200, resp.text
    assert (
        store.expand_and_fetch_subgraph.call_args.kwargs.get("per_type_cap")
        == forwarded
    )
