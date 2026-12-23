"""Explorer Find by class name / label (issue #332), across graph backends.

* **Delta / Lakebase** run the stores' real Preview SQL against the in-memory
  SQLite doubles, through the entity-search index and through the SPO fallback.
* **Cap / priority** use a scripted store: 501-row probes on both lookups.
* **Neo4j** runs the real Store over a scripted Cypher connection.

Scenario: class ``Study`` (label "Clinical Study") has instances ``ABC-301..303``
whose labels and URIs never mention "study"; ``ABC-304`` is a Study whose label
contains "study"; ``doc1`` is a ``Doc`` labelled "Study protocol".
"""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

from back.core.graphdb.constants import RDF_TYPE, RDFS_LABEL
from back.core.graphdb.entity_search import preview_select_sql

pytestmark = pytest.mark.unit

STUDY, DOC, PERSON = "http://ex/Study", "http://ex/Doc", "http://ex/Person"
A301, A302, A303, A304 = (f"http://ex/abc-{n}" for n in (301, 302, 303, 304))
DOC1, P1 = "http://ex/doc1", "http://ex/p1"
STUDY_INSTANCES = {A301, A302, A303, A304}
TEXT_HITS = {A304, DOC1}  # label/URI "contains study"


def _t(s: str, p: str, o: str) -> dict[str, str]:
    return {"subject": s, "predicate": p, "object": o}


TRIPLES = [
    *(_t(u, RDF_TYPE, STUDY) for u in (A301, A302, A303, A304)),
    _t(A301, RDFS_LABEL, "ABC-301"),
    _t(A302, RDFS_LABEL, "ABC-302"),
    _t(A303, RDFS_LABEL, "ABC-303"),
    _t(A304, RDFS_LABEL, "Pilot study"),
    _t(DOC1, RDF_TYPE, DOC),
    _t(DOC1, RDFS_LABEL, "Study protocol"),
    _t(P1, RDF_TYPE, PERSON),
    _t(P1, RDFS_LABEL, "Ada"),
]


def _uris(rows: list[dict[str, str]]) -> list[str]:
    return [r["uri"] for r in rows]


# ---------------------------------------------------------------------------
# Delta and Lakebase: real SQL over SQLite doubles
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _no_policy_rebuild(monkeypatch):
    monkeypatch.setattr(
        "back.core.graphdb.search_cache.rebuild_graph_cache_if_enabled",
        lambda *args, **kwargs: None,
    )


@pytest.fixture(params=["delta", "lakebase"])
def sql_store(request):
    """``(store, relation)`` with the entity-search index built."""
    pytest.importorskip("psycopg")
    from tests.units.graphdb.test_overrides_behaviour import DeltaHarness, LakebaseHarness

    h = DeltaHarness() if request.param == "delta" else LakebaseHarness()
    h.seed_mapped(TRIPLES)
    h.store.rebuild_adjacency(h.table)
    name = h.store.physical_table_id(h.table) if h.name == "delta" else h.table
    return h.store, name


@pytest.fixture(params=["index", "spo"])
def path(request, sql_store):
    """The same store read through the entity-search index or the SPO fallback."""
    store, name = sql_store
    store.set_search_cache_mode("auto" if request.param == "index" else "force_off")
    assert store.entity_search_ready(name) is (request.param == "index")
    return store, name


def _preview(store, name, **kw):
    kw.setdefault("value", "study")
    kw.setdefault("limit", 501)
    return store.find_preview_seeds(name, field="any", match_type="contains", **kw)


class TestSQLBackends:
    def test_class_match_returns_instances_whose_ids_lack_the_class_name(self, path):
        store, name = path
        rows = _preview(store, name, class_uris=[STUDY])
        assert set(_uris(rows)) == STUDY_INSTANCES | TEXT_HITS

    def test_an_instance_matching_label_and_class_is_returned_once(self, path):
        store, name = path
        rows = _uris(_preview(store, name, class_uris=[STUDY]))
        assert rows.count(A304) == 1
        assert len(rows) == len(set(rows))

    def test_without_class_match_results_are_unchanged(self, path):
        store, name = path
        before = _preview(store, name)
        assert set(_uris(before)) == TEXT_HITS
        assert _preview(store, name, class_uris=[]) == before

    def test_multiple_matched_classes_union_their_instances(self, path):
        store, name = path
        rows = _preview(store, name, value="ada", class_uris=[STUDY, DOC])
        assert set(_uris(rows)) == STUDY_INSTANCES | {DOC1, P1}

    def test_entity_filter_on_another_class_drops_class_instances(self, path):
        store, name = path
        rows = _preview(store, name, entity_type=DOC, class_uris=[STUDY])
        assert _uris(rows) == [DOC1]

    def test_entity_filter_on_the_matched_class_keeps_all_its_instances(self, path):
        store, name = path
        rows = _preview(store, name, entity_type=STUDY, class_uris=[STUDY])
        assert set(_uris(rows)) == STUDY_INSTANCES

    def test_rows_carry_type_and_label(self, path):
        store, name = path
        rows = {r["uri"]: r for r in _preview(store, name, class_uris=[STUDY])}
        assert rows[A301] == {"uri": A301, "type": STUDY, "label": "ABC-301"}

    def test_class_with_no_instances_adds_nothing(self, path):
        store, name = path
        rows = _preview(store, name, class_uris=["http://ex/Unbuilt"])
        assert set(_uris(rows)) == TEXT_HITS

    def test_unbounded_preview_never_expands_classes(self, path):
        store, name = path
        rows = _preview(store, name, limit=0, class_uris=[STUDY])
        assert set(_uris(rows)) == TEXT_HITS

    def test_result_count_respects_the_limit(self, path):
        store, name = path
        rows = _preview(store, name, limit=3, class_uris=[STUDY])
        assert len(rows) == 3


# ---------------------------------------------------------------------------
# Cap and priority: scripted 501-row probes
# ---------------------------------------------------------------------------


def _scripted_index_store(text_n: int, class_n: int, text_type: str = DOC, class_type: str = STUDY):
    from tests.units.graphdb.test_graphdb_adjacency_contract import FakeStore

    class Store(FakeStore):
        def execute_query(self, query: str) -> list[dict[str, Any]]:
            self.queries.append(query)
            if "type_uri IN" in query:
                return [
                    {"uri": f"http://ex/c{i:04d}", "type_uri": class_type, "label": f"ABC-{i}"}
                    for i in range(class_n)
                ]
            return [
                {"uri": f"http://ex/t{i:04d}", "type_uri": text_type, "label": f"study {i}"}
                for i in range(text_n)
            ]

    store = Store()
    store._search_ready = True
    return store


class TestCapAndPriority:
    def test_class_rows_appear_when_label_hits_fill_the_probe(self):
        store = _scripted_index_store(text_n=501, class_n=501)
        rows = _uris(_preview(store, "g", class_uris=[STUDY]))
        assert len(rows) == 501
        assert sum("/c" in u for u in rows) == 250
        assert sum("/t" in u for u in rows) == 251

    def test_both_lookups_run_even_when_label_hits_fill_the_probe(self):
        store = _scripted_index_store(text_n=501, class_n=5)
        rows = _uris(_preview(store, "g", class_uris=[STUDY]))
        assert len(store.queries) == 2
        assert sum("/c" in u for u in rows) == 5

    def test_merged_rows_never_exceed_the_probe_limit(self):
        store = _scripted_index_store(text_n=300, class_n=501)
        assert len(_preview(store, "g", class_uris=[STUDY])) == 501

    def test_search_without_class_match_runs_the_existing_query_only(self):
        store = _scripted_index_store(text_n=501, class_n=501)
        _preview(store, "g")
        assert store.queries == [
            preview_select_sql(
                search_table="g_entity_search",
                entity_type="",
                field="any",
                match_type="contains",
                value="study",
                limit=501,
                escape=store._sql_escape,
            )
        ]

    def test_spo_fallback_runs_one_seed_query_per_class_not_per_instance(self):
        from tests.units.graphdb.test_graphdb_adjacency_contract import FakeStore

        class Store(FakeStore):
            seeds: list[dict[str, Any]] = []
            meta_calls = 0

            def find_seed_subjects(self, table_name, **kw):
                self.seeds.append(kw)
                if kw.get("entity_type"):
                    return {f"http://ex/{kw['entity_type'][-1]}{i:04d}" for i in range(501)}
                return {f"http://ex/t{i:04d}" for i in range(501)}

            def get_entity_metadata(self, table_name, subjects):
                self.meta_calls += 1
                return [{"uri": s, "type": "", "label": ""} for s in subjects]

        store = Store()
        store.seeds = []
        rows = _uris(_preview(store, "g", class_uris=["http://ex/A", "http://ex/B"]))
        assert len(rows) == 501
        assert sum("/t" in u for u in rows) == 251
        assert [s.get("entity_type", "") for s in store.seeds] == ["", "http://ex/A"]
        assert store.meta_calls == 2


# ---------------------------------------------------------------------------
# Final 500-row preview: real merge + GraphFilter.preview (audit F1 / F2)
# ---------------------------------------------------------------------------

ONTOLOGY = [{"uri": STUDY, "name": "Study", "label": "Clinical Study"}]
# Type URIs chosen so the class type sorts last ("Zeta") or first ("Aaa").
LAST, FIRST, MIDDLE = "http://ex/Zeta", "http://ex/Aaa", "http://ex/Mmm"


def _final(store, value="study", ontology=None):
    from back.objects.digitaltwin.explorer.GraphFilter import GraphFilter

    classes = ontology if ontology is not None else [{"uri": LAST}, {"uri": FIRST}, *ONTOLOGY]
    return GraphFilter.preview(store, "g", "", "any", "contains", value, ontology_classes=classes)


def _class_seeds(out) -> list[dict[str, str]]:
    return [s for s in out["seeds"] if "/c" in s["uri"]]


def _text_seeds(out) -> list[dict[str, str]]:
    return [s for s in out["seeds"] if "/t" in s["uri"]]


def _matching(class_type: str) -> list[dict[str, str]]:
    name = class_type.rsplit("/", 1)[-1]
    return [{"uri": class_type, "name": name}]


class TestFinalPreview:
    def test_501_label_hits_and_one_class_hit_sorting_last_keep_the_class_hit(self):
        """Audit F1 reproduction: the trim to 500 used to drop this row."""
        store = _scripted_index_store(501, 1, text_type=MIDDLE, class_type=LAST)
        out = _final(store, value="zeta", ontology=_matching(LAST))
        assert len(out["seeds"]) == 500
        assert [s["uri"] for s in _class_seeds(out)] == ["http://ex/c0000"]
        assert out["capped"] is True
        assert out["total"] == 501

    @pytest.mark.parametrize("class_type", [LAST, FIRST])
    @pytest.mark.parametrize("class_n,expected_class", [(1, 1), (2, 1), (501, 249)])
    def test_class_priority_survives_sorting_and_trimming(
        self, class_type, class_n, expected_class
    ):
        """Same seeds whether the class type sorts before or after the label hits."""
        store = _scripted_index_store(501, class_n, text_type=MIDDLE, class_type=class_type)
        out = _final(store, value=class_type.rsplit("/", 1)[-1], ontology=_matching(class_type))
        assert len(out["seeds"]) == 500
        assert len(_class_seeds(out)) == expected_class
        assert len(_text_seeds(out)) == 500 - expected_class

    def test_final_seeds_are_sorted_for_display(self):
        store = _scripted_index_store(501, 501, text_type=MIDDLE, class_type=FIRST)
        out = _final(store, value="aaa", ontology=_matching(FIRST))
        keys = [(s["type"], s["label"]) for s in out["seeds"]]
        assert keys == sorted(keys)

    def test_complete_label_results_are_all_shown_with_class_rows_filling_the_rest(self):
        """Audit F2: 300 label hits + 501 class rows → probe 300 + 201, final 300 + 200."""
        store = _scripted_index_store(300, 501, text_type=MIDDLE, class_type=LAST)
        out = _final(store, value="zeta", ontology=_matching(LAST))
        assert len(_text_seeds(out)) == 300
        assert len(_class_seeds(out)) == 200
        assert out["capped"] is True
        assert out["total"] == 501

    def test_complete_label_results_without_overflow_are_not_capped(self):
        store = _scripted_index_store(300, 150, text_type=MIDDLE, class_type=LAST)
        out = _final(store, value="zeta", ontology=_matching(LAST))
        assert (len(_text_seeds(out)), len(_class_seeds(out))) == (300, 150)
        assert out["capped"] is False
        assert out["total"] == 450

    def test_truncated_label_results_use_the_251_250_probe_split(self):
        store = _scripted_index_store(501, 501, text_type=MIDDLE, class_type=LAST)
        out = _final(store, value="zeta", ontology=_matching(LAST))
        assert len(_text_seeds(out)) == 251
        assert len(_class_seeds(out)) == 249
        assert out["capped"] is True

    def test_spo_fallback_keeps_the_class_hit_through_the_final_trim(self):
        from tests.units.graphdb.test_graphdb_adjacency_contract import FakeStore

        class Store(FakeStore):
            def find_seed_subjects(self, table_name, **kw):
                if kw.get("entity_type"):
                    return {"http://ex/c0000"}
                return {f"http://ex/t{i:04d}" for i in range(501)}

            def get_entity_metadata(self, table_name, subjects):
                return [
                    {"uri": s, "type": LAST if "/c" in s else MIDDLE, "label": s[-5:]}
                    for s in subjects
                ]

        out = _final(Store(), value="zeta", ontology=_matching(LAST))
        assert len(out["seeds"]) == 500
        assert [s["uri"] for s in _class_seeds(out)] == ["http://ex/c0000"]

    @pytest.mark.parametrize("ontology", [None, [{"uri": PERSON, "name": "Person"}], []])
    def test_without_class_match_final_seeds_are_unchanged(self, ontology):
        """No class match: one query and exactly the pre-#332 trim/sort result."""
        from back.core.graphdb.entity_search import sort_preview_rows
        from back.core.w3c.rdf_utils import uri_local_name

        store = _scripted_index_store(501, 501, text_type=MIDDLE)
        rows = store.execute_query("label lookup")
        store.queries.clear()
        out = _final(store, ontology=ontology or [])

        before = sort_preview_rows(
            [{"uri": r["uri"], "type": r["type_uri"], "label": r["label"]} for r in rows]
        )[:500]
        expected = sorted(
            (
                {
                    "uri": r["uri"],
                    "type": uri_local_name(r["type"]),
                    "type_uri": r["type"],
                    "label": r["label"],
                }
                for r in before
            ),
            key=lambda s: (s["type"], s["label"]),
        )
        assert len(store.queries) == 1
        assert out["seeds"] == expected
        assert (out["total"], out["capped"]) == (501, True)


@pytest.fixture(params=["delta", "lakebase"])
def two_graphs(request):
    """Store with a derived-only Study instance; index built for both graphs."""
    pytest.importorskip("psycopg")
    from tests.units.graphdb.test_overrides_behaviour import DeltaHarness, LakebaseHarness

    h = DeltaHarness() if request.param == "delta" else LakebaseHarness()
    h.seed_mapped(TRIPLES)
    h.seed_derived("reasoning", [_t(DERIVED_STUDY, RDF_TYPE, STUDY)])
    h.store.rebuild_adjacency(h.table)
    certified = h.store.physical_table_id(h.table) if h.name == "delta" else h.table
    return h.store, certified, h.store.synced_table_name(h.table)


DERIVED_STUDY = "http://ex/abc-399"


class TestAssertedGraph:
    def test_original_graph_class_match_reads_the_asserted_index_only(self, two_graphs):
        store, _certified, original = two_graphs
        assert store.entity_search_ready(original) is True
        rows = _preview(store, original, class_uris=[STUDY])
        assert set(_uris(rows)) == STUDY_INSTANCES | TEXT_HITS

    def test_certified_graph_class_match_includes_the_derived_instance(self, two_graphs):
        store, certified, _original = two_graphs
        rows = _preview(store, certified, class_uris=[STUDY])
        assert set(_uris(rows)) == STUDY_INSTANCES | TEXT_HITS | {DERIVED_STUDY}


# ---------------------------------------------------------------------------
# Neo4j: real Store over a scripted Cypher connection
# ---------------------------------------------------------------------------


class _CypherGraph:
    """Answers exactly the Cypher the Neo4j Preview path emits."""

    def __init__(self, marker: str) -> None:
        self.marker = marker
        self.nodes: dict[str, dict[str, Any]] = {}
        self.label_map: dict[str, str] = {}
        self.statements: list[str] = []
        for t in TRIPLES:
            node = self.nodes.setdefault(t["subject"], {"labels": [], "name": None})
            if t["predicate"] == RDF_TYPE:
                label = t["object"].rsplit("/", 1)[-1]
                node["labels"].append(label)
                self.label_map[label] = t["object"]
            else:
                node["name"] = t["object"]

    def _matches(self, uri: str, node: dict[str, Any], where: str, val: str) -> bool:
        hits = []
        if "n.name" in where:
            hits.append(val in (node["name"] or "").lower())
        if "n.uri" in where:
            hits.append(val in uri.lower())
        return any(hits)

    def run(self, cypher: str, **params: Any) -> list[dict[str, Any]]:
        c = " ".join(cypher.split())
        self.statements.append(c)
        if c.startswith("MATCH (s:`__GraphSchema`"):
            return [
                {"label_map": json.dumps(self.label_map), "reltype_map": "{}", "prop_map": "{}"}
            ]
        m = re.match(r"MATCH \(n:`\w+`:`(\w+)`\) RETURN DISTINCT n\.uri AS subject LIMIT (\d+)$", c)
        if m:
            uris = [u for u, n in self.nodes.items() if m.group(1) in n["labels"]]
            return [{"subject": u} for u in uris[: int(m.group(2))]]
        m = re.match(
            r"MATCH \(n:`\w+`\) WHERE (.+) RETURN DISTINCT n\.uri AS subject LIMIT (\d+)$", c
        )
        if m:
            uris = [
                u for u, n in self.nodes.items() if self._matches(u, n, m.group(1), params["val"])
            ]
            return [{"subject": u} for u in uris[: int(m.group(2))]]
        if "WHERE n.uri IN $subjects" in c:
            return [
                {"uri": u, "classes": list(self.nodes[u]["labels"]), "name": self.nodes[u]["name"]}
                for u in params["subjects"]
                if u in self.nodes
            ]
        raise AssertionError(f"unexpected Cypher: {c}")


@pytest.fixture
def neo4j_store():
    pytest.importorskip("neo4j")
    from tests.units.graphdb.test_neo4j_store import _store

    store = _store()
    graph = _CypherGraph("g")
    store._connection.run = graph.run  # type: ignore[assignment]
    return store, graph


class TestNeo4j:
    def test_class_match_returns_instances_through_label_scan(self, neo4j_store):
        store, graph = neo4j_store
        rows = _preview(store, "g", class_uris=[STUDY])
        assert set(_uris(rows)) == STUDY_INSTANCES | TEXT_HITS
        assert (
            "MATCH (n:`g`:`Study`) RETURN DISTINCT n.uri AS subject LIMIT 501" in graph.statements
        )

    def test_label_and_class_match_is_returned_once(self, neo4j_store):
        store, _graph = neo4j_store
        rows = _uris(_preview(store, "g", class_uris=[STUDY]))
        assert len(rows) == len(set(rows))

    def test_without_class_match_results_and_queries_are_unchanged(self, neo4j_store):
        store, graph = neo4j_store
        rows = _preview(store, "g")
        assert set(_uris(rows)) == TEXT_HITS
        assert not any(":`Study`" in s for s in graph.statements)

    def test_rows_carry_class_iri_and_name(self, neo4j_store):
        store, _graph = neo4j_store
        rows = {r["uri"]: r for r in _preview(store, "g", class_uris=[STUDY])}
        assert rows[A302] == {"uri": A302, "type": STUDY, "label": "ABC-302"}
