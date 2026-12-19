"""Explorer per-type cap (#331) in GraphFilter for stores without one-statement SQL (Neo4j)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.neo4j.TypedNeighborOps import TypedNeighborOps
from back.objects.digitaltwin.explorer.GraphFilter import GraphFilter

pytestmark = pytest.mark.unit

STUDY = "http://ex/study"
BELONGS = "http://ex/belongsTo"
IN_COUNTRY = "http://ex/inCountry"
LOCATED_IN = "http://ex/locatedIn"

TYPES = {
    STUDY: "http://ex/Study",
    "http://ex/c0": "http://ex/Country",
    "http://ex/c1": "http://ex/Country",
}
EDGES = [(STUDY, IN_COUNTRY, "http://ex/c0"), (STUDY, IN_COUNTRY, "http://ex/c1")]
for _i in range(25):
    TYPES[f"http://ex/m{_i:02d}"] = "http://ex/Milestone"
    EDGES.append((f"http://ex/m{_i:02d}", BELONGS, STUDY))
for _i in range(30):
    TYPES[f"http://ex/site{_i:02d}"] = "http://ex/Site"
    EDGES.append((f"http://ex/site{_i:02d}", LOCATED_IN, "http://ex/c0"))


def _edge(seed, predicate, direction, entity):
    keys = ("seed", "predicate", "direction", "entity", "entity_type")
    return dict(
        zip(keys, (seed, predicate, direction, entity, TYPES.get(entity)), strict=True)
    )


class TypedStore:
    """Neo4j-shaped store: one typed hop at a time, no expand_and_fetch_subgraph."""

    def expand_typed_neighbors(self, graph_name, uris):
        out = [_edge(s, p, "out", o) for s, p, o in EDGES if s in uris]
        return out + [_edge(o, p, "in", s) for s, p, o in EDGES if o in uris]

    def get_triples_for_subjects(self, graph_name, subjects):
        return [{"subject": s, "predicate": "p", "object": "o"} for s in subjects]


def test_generic_expand_caps_per_type_and_reports_true_counts():
    payload = GraphFilter.expand(TypedStore(), "g", [STUDY], depth=2, per_type_cap=20)

    assert payload["expanded_count"] == 1 + 20 + 2 + 20
    assert payload["per_type_cap"] == 20
    assert {
        (c["seed"], c["entity_type"], c["count"]) for c in payload["type_counts"]
    } == {
        (STUDY, "http://ex/Milestone", 25),
        (STUDY, "http://ex/Country", 2),
        ("http://ex/c0", "http://ex/Site", 30),
    }


def test_single_statement_stores_get_the_cap_only_when_set():
    store = MagicMock(spec=["expand_and_fetch_subgraph"])
    store.expand_and_fetch_subgraph.return_value = {}
    GraphFilter.expand(store, "g", [STUDY], per_type_cap=0)
    assert "per_type_cap" not in store.expand_and_fetch_subgraph.call_args.kwargs
    GraphFilter.expand(store, "g", [STUDY], per_type_cap=20)
    assert store.expand_and_fetch_subgraph.call_args.kwargs["per_type_cap"] == 20


def test_expand_type_pages_a_group_without_sql():
    page = GraphFilter.expand_type(
        TypedStore(),
        "g",
        STUDY,
        "http://ex/Milestone",
        BELONGS,
        "in",
        offset=20,
        limit=20,
    )
    assert page["members"] == [f"http://ex/m{i}" for i in range(20, 25)]
    assert (page["total"], page["next_offset"], page["has_more"]) == (25, 25, False)
    assert page["count"] == 5


@pytest.mark.parametrize("direction,offset", [("both", 0), ("in", "x")])
def test_expand_type_validates_input(direction, offset):
    with pytest.raises(ValidationError):
        GraphFilter.expand_type(
            TypedStore(), "g", STUDY, "t", BELONGS, direction, offset=offset
        )


def test_neo4j_neighbour_with_two_types_counts_under_the_smaller_one():
    conn = MagicMock()
    row = {
        "seed": STUDY,
        "reltype": "BELONGS",
        "outgoing": False,
        "entity": "http://ex/m1",
    }
    conn.run.return_value = [{**row, "classes": ["Milestone", "Event"]}]
    ops = TypedNeighborOps(conn)
    ops._schema = MagicMock()
    ops._schema.load.return_value = {
        "label_map": {"Milestone": "http://ex/Milestone", "Event": "http://ex/Event"},
        "reltype_map": {"BELONGS": BELONGS},
    }

    [edge] = ops.expand_typed_neighbors("g", {STUDY})
    assert (edge["predicate"], edge["direction"], edge["entity_type"]) == (
        BELONGS,
        "in",
        "http://ex/Event",
    )
