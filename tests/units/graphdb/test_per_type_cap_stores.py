"""Explorer per-type cap (#331) on the Delta and Lakebase stores (SQLite doubles)."""

from __future__ import annotations

import pytest

pytest.importorskip("psycopg")

from tests.units.graphdb.test_overrides_behaviour import (  # noqa: E402
    DeltaHarness,
    LakebaseHarness,
    T,
)

pytestmark = pytest.mark.unit

RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
STUDY = "http://ex/study"
BELONGS = "http://ex/belongsTo"
IN_COUNTRY = "http://ex/inCountry"
LOCATED_IN = "http://ex/locatedIn"
MILESTONE = "http://ex/Milestone"
EVENT = "http://ex/Event"
COUNTRY = "http://ex/Country"
SITE = "http://ex/Site"

MILESTONES = [f"http://ex/m{i:02d}" for i in range(24)]
COUNTRIES = [f"http://ex/c{i}" for i in range(3)]
SITES = [f"http://ex/site{i:02d}" for i in range(30)]

TRIPLES = [T(STUDY, RDF_TYPE, "http://ex/Study")]
TRIPLES += [
    t for m in MILESTONES for t in (T(m, RDF_TYPE, MILESTONE), T(m, BELONGS, STUDY))
]
# Typed twice: counted under the smaller type URI (Event).
TRIPLES += [
    T("http://ex/m99", RDF_TYPE, MILESTONE),
    T("http://ex/m99", RDF_TYPE, EVENT),
    T("http://ex/m99", BELONGS, STUDY),
]
TRIPLES += [
    t for c in COUNTRIES for t in (T(c, RDF_TYPE, COUNTRY), T(STUDY, IN_COUNTRY, c))
]
TRIPLES += [
    t for s in SITES for t in (T(s, RDF_TYPE, SITE), T(s, LOCATED_IN, COUNTRIES[0]))
]
TRIPLES += [
    T("http://ex/site_x", RDF_TYPE, SITE),
    T("http://ex/site_x", LOCATED_IN, COUNTRIES[1]),
]


@pytest.fixture(autouse=True)
def _no_policy_rebuild(monkeypatch):
    monkeypatch.setattr(
        "back.core.graphdb.search_cache.rebuild_graph_cache_if_enabled",
        lambda *args, **kwargs: None,
    )


@pytest.fixture(
    params=[
        (DeltaHarness, False),
        (DeltaHarness, True),
        (LakebaseHarness, False),
        (LakebaseHarness, True),
    ],
    ids=["delta", "delta-adjacency", "lakebase", "lakebase-adjacency"],
)
def store_graph(request):
    harness_cls, adjacency = request.param
    h = harness_cls()
    h.seed_mapped(TRIPLES)
    if adjacency:
        h.store.rebuild_adjacency(h.table)
    graph = h.store.physical_table_id(h.table) if h.name == "delta" else h.table
    return h.store, graph


def _subjects(payload, prefix="http://"):
    return {t["subject"] for t in payload["results"] if t["subject"].startswith(prefix)}


def test_cap_keeps_n_per_type_and_reports_true_counts(store_graph):
    store, graph = store_graph
    payload = store.expand_and_fetch_subgraph(
        graph, [STUDY], 2, 1000, 10_000, per_type_cap=20
    )

    assert len(_subjects(payload, "http://ex/m")) == 21  # 20 milestones + the Event
    assert (
        len(_subjects(payload, "http://ex/site")) == 21
    )  # 20 sites of c0 + the one of c1
    assert payload["per_type_cap"] == 20
    counts = {
        (c["seed"], c["entity_type"], c["predicate"], c["direction"]): c["count"]
        for c in payload["type_counts"]
    }
    # Every hop-1 group, plus the hop-2 group the cap cut (c0's 30 sites).
    assert counts == {
        (STUDY, MILESTONE, BELONGS, "in"): 24,
        (STUDY, EVENT, BELONGS, "in"): 1,
        (STUDY, COUNTRY, IN_COUNTRY, "out"): 3,
        (COUNTRIES[0], SITE, LOCATED_IN, "in"): 30,
    }


def test_no_cap_keeps_the_old_payload(store_graph):
    store, graph = store_graph
    payload = store.expand_and_fetch_subgraph(graph, [STUDY], 2, 1000, 10_000)
    assert len(_subjects(payload, "http://ex/site")) == 31
    assert "type_counts" not in payload


def test_entity_cap_still_keeps_the_nearest_hops(store_graph):
    store, graph = store_graph
    payload = store.expand_and_fetch_subgraph(
        graph, [STUDY], 2, 6, 10_000, per_type_cap=20
    )
    assert STUDY in _subjects(payload)
    assert len(_subjects(payload)) == 6
    assert not _subjects(payload, "http://ex/site")
    assert payload["capped"] is True
    # Counts only for kept seeds; c0 is kept, so its cut group of sites is reported.
    assert {c["seed"] for c in payload["type_counts"]} <= _subjects(payload)


def test_page_offsets_follow_the_cap_order(store_graph):
    store, graph = store_graph
    capped = store.expand_and_fetch_subgraph(
        graph, [STUDY], 1, 1000, 10_000, per_type_cap=20
    )
    loaded = _subjects(capped, "http://ex/m") - {"http://ex/m99"}

    page = store.typed_neighbors_page(graph, STUDY, MILESTONE, BELONGS, "in", 20, 20)

    assert page["total"] == 24
    assert loaded.isdisjoint(page["members"])
    assert loaded | set(page["members"]) == set(MILESTONES)
    out = store.typed_neighbors_page(graph, STUDY, COUNTRY, IN_COUNTRY, "out", 0, 2)
    assert out == {"members": COUNTRIES[:2], "total": 3}
    assert (
        store.typed_neighbors_page(graph, STUDY, COUNTRY, IN_COUNTRY, "out", 5, 2)[
            "members"
        ]
        == []
    )
