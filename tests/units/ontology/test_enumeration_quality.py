"""Enumeration attributes in SHACL, Data Quality and mapping diagnostics (#261)."""

import asyncio
import copy
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from rdflib import Graph, Literal
from rdflib.collection import Collection

from api.routers.internal import ontology as routes
from back.core.graphdb.constants import RDF_TYPE
from back.core.w3c.shacl.constants import SH
from back.core.w3c.shacl.SHACLService import SHACLService
from back.objects.digitaltwin.node.NodeShaclService import NodeShaclService
from back.objects.digitaltwin.quality.TwinDataQualityRun import TwinDataQualityRun
from back.objects.mapping.Mapping import Mapping
from back.objects.mapping.MappingDiagnostics import MappingDiagnostics
from back.objects.ontology.Enumeration import Enumeration
from back.objects.registry.gitsync.DomainRepoLayout import DomainRepoLayout

BASE = "http://test.org/ontology#"
DATA = "http://test.org/ontology/"
VALUES = ["open", "l'été"]
STORED = {
    "id": "manual",
    "category": "completeness",
    "target_class": "Order",
    "target_class_uri": BASE + "Order",
    "property_uri": BASE + "status",
    "shacl_type": "sh:minCount",
    "parameters": {"sh:minCount": 1},
    "enabled": True,
}


@pytest.fixture
def ontology():
    return {
        "name": "Test",
        "base_uri": BASE,
        "classes": [
            {
                "name": "Order",
                "uri": BASE + "Order",
                "dataProperties": [
                    {"name": "status", "enumValues": [{"value": v} for v in VALUES]}
                ],
            },
            {
                "name": "Rush",
                "uri": BASE + "Rush",
                "parent": "Order",
                "dataProperties": [{"name": "status", "inherited": True}],
            },
        ],
        "properties": [],
    }


@pytest.fixture
def domain(ontology):
    dom = MagicMock()
    dom.ontology = ontology
    dom.shacl_shapes = [dict(STORED)]
    dom.if_then_rules = []
    dom.get_classes.return_value = ontology["classes"]
    dom._data = {"domain": {"info": {"name": "Test"}}, "ontology": ontology}
    return dom


def _shape(ontology, cls="Order"):
    shapes = Enumeration.derived_shapes(ontology)
    return next(s for s in shapes if s["target_class"] == cls)


def _triples():
    rows = [("o1", "open"), ("o2", "Open"), ("o3", ""), ("o4", "l'été"), ("o5", "lost")]
    out = []
    for subject, value in rows:
        out.append({"subject": subject, "predicate": RDF_TYPE, "object": BASE + "Order"})
        out.append({"subject": subject, "predicate": DATA + "status", "object": value})
    out.append({"subject": "o6", "predicate": RDF_TYPE, "object": BASE + "Order"})
    out.append({"subject": "x1", "predicate": RDF_TYPE, "object": BASE + "Other"})
    out.append({"subject": "x1", "predicate": DATA + "status", "object": "nope"})
    return out


EXPECTED = {("o2", "Open"), ("o5", "lost")}


class TestShaclIn:
    def test_turtle_links_the_list_and_round_trips(self, ontology):
        svc = SHACLService(BASE)
        turtle = svc.generate_turtle([_shape(ontology)])
        graph = Graph().parse(data=turtle)
        heads = list(graph.objects(None, SH["in"]))
        assert len(heads) == 1
        assert list(Collection(graph, heads[0])) == [Literal(v) for v in VALUES]
        parsed = svc.import_shapes(turtle)
        assert len(parsed) == 1
        assert parsed[0]["shacl_type"] == "sh:in"
        assert parsed[0]["category"] == "conformance"
        assert parsed[0]["parameters"] == {"sh:in": VALUES}

    def test_sql_finds_only_unexpected_values(self, ontology):
        db = sqlite3.connect(":memory:")
        db.execute("CREATE TABLE t (subject TEXT, predicate TEXT, object TEXT)")
        db.executemany("INSERT INTO t VALUES (:subject, :predicate, :object)", _triples())
        sql = SHACLService.shape_to_sql(_shape(ontology), "t")
        assert set(db.execute(sql).fetchall()) == EXPECTED

    def test_in_memory_matches_sql(self, ontology):
        shape = _shape(ontology)
        assert SHACLService.supports_in_memory(shape)
        found = SHACLService.evaluate_shape_in_memory(shape, _triples())
        assert {(v["s"], v["val"]) for v in found} == EXPECTED

    def test_backslash_is_escaped_for_spark(self, ontology):
        shape = {**_shape(ontology), "parameters": {"sh:in": ["a\\"]}}
        assert "NOT IN ('a\\\\')" in SHACLService.shape_to_sql(shape, "t")

    def test_empty_list_is_not_translated(self, ontology):
        shape = {**_shape(ontology), "parameters": {"sh:in": []}}
        assert SHACLService.shape_to_sql(shape, "t") is None


class TestDerivedShapes:
    def test_bulk_run_covers_subclasses(self, domain):
        run = TwinDataQualityRun.from_request(domain, {})
        assert [s["target_class"] for s in run.shapes] == ["Order", "Order", "Rush"]

    def test_derived_rule_can_be_selected_alone(self, domain, ontology):
        wanted = _shape(ontology)["id"]
        run = TwinDataQualityRun.from_request(domain, {"shape_ids": [wanted]})
        assert [s["id"] for s in run.shapes] == [wanted]

    def test_dimension_filter_applies(self, domain):
        run = TwinDataQualityRun.from_request(domain, {"dimensions": ["completeness"]})
        assert [s["id"] for s in run.shapes] == ["manual"]

    def test_entity_check_counts_an_inherited_rule_once(self, domain):
        assert NodeShaclService.count_applicable(domain, "Rush") == 2

    def test_ids_are_stable_when_the_list_changes(self, ontology):
        before = _shape(ontology)["id"]
        ontology["classes"][0]["dataProperties"][0]["enumValues"] = [{"value": "x"}]
        assert _shape(ontology)["id"] == before

    def test_nothing_is_stored(self, domain):
        before = copy.deepcopy(domain.ontology)
        Enumeration.effective_shapes(domain)
        assert domain.shacl_shapes == [STORED]
        assert domain.ontology == before

    def test_git_export_contains_the_rule(self, ontology):
        doc = {"info": {}, "versions": {"1": {"ontology": ontology}}, "ontology": ontology}
        files, errors = DomainRepoLayout.generate_turtle(doc, "test", "1")
        assert errors == []
        assert "sh:in" in files["ontology/shacl.ttl"]


class TestRoutes:
    @pytest.fixture(autouse=True)
    def _domain(self, monkeypatch, domain):
        monkeypatch.setattr(routes, "get_domain", lambda _mgr: domain)

    def test_list_keeps_derived_rules_apart(self):
        out = asyncio.run(routes.list_shapes(session_mgr=None, category=""))
        assert [s["id"] for s in out["shapes"]] == ["manual"]
        assert {s["target_class"] for s in out["derived_shapes"]} == {"Order", "Rush"}
        assert all(s["derived"] for s in out["derived_shapes"])

    def test_list_filters_derived_rules_by_category(self):
        out = asyncio.run(routes.list_shapes(session_mgr=None, category="completeness"))
        assert out["derived_shapes"] == []

    def test_reimporting_the_export_does_not_store_derived_rules(self, domain):
        turtle = asyncio.run(routes.get_shacl_turtle(session_mgr=None))["turtle"]
        assert "sh:in" in turtle
        domain.shacl_shapes = []
        request = SimpleNamespace(json=AsyncMock(return_value={"turtle": turtle}))
        out = asyncio.run(routes.import_shacl(request, session_mgr=None))
        assert [s["shacl_type"] for s in out["shapes"]] == ["sh:minCount"]


class TestMappingDiagnostics:
    def _run(self, ontology, enum_rows, *, cls="Order", rows=5, **entity):
        item = {
            "ontology_class": BASE + cls,
            "ontology_class_label": cls,
            "sql_query": "SELECT id, st FROM src LIMIT 10",
            "id_column": "id",
            "attribute_mappings": {"status": "st"},
            **entity,
        }
        dom = MagicMock()
        dom.ontology = ontology
        dom.assignment = {"entities": [item], "relationships": []}
        self.queries = []

        def execute(sql):
            if "_diag_enum" not in sql:
                return [{"cnt": rows}]
            self.queries.append(sql)
            if isinstance(enum_rows, Exception):
                raise enum_rows
            return [{"val": v} for v in enum_rows]

        client = MagicMock()
        client.execute_query.side_effect = execute
        mapping = Mapping(dom)
        mapping._fetch_live_columns = lambda _c: {}
        mapping._run_permission_checks = lambda _c: {
            "checks": [],
            "summary": {"ok": 0, "warnings": 0, "errors": 0},
        }
        result = MappingDiagnostics(mapping).run(client=client)["entities"][0]
        checks = [c for c in result["checks"] if c["check"].startswith("enum_values:")]
        return result, checks

    def test_unexpected_values_are_a_warning(self, ontology):
        result, checks = self._run(ontology, ["lost"])
        assert result["status"] == "warning"
        assert checks[0]["check"] == "enum_values:status"
        assert "'lost'" in checks[0]["detail"]
        assert "'l''été'" in self.queries[0]
        assert "LIMIT 10" not in self.queries[0]

    def test_clean_column_adds_nothing(self, ontology):
        result, checks = self._run(ontology, [])
        assert (result["status"], checks) == ("ok", [])

    def test_subclass_uses_the_inherited_list(self, ontology):
        assert self._run(ontology, ["lost"], cls="Rush")[1]

    def test_long_lists_are_capped(self, ontology):
        detail = self._run(ontology, [f"v{i:02}" for i in range(21)])[1][0]["detail"]
        assert "'v19'" in detail and "'v20'" not in detail
        assert detail.endswith("and more")

    def test_probe_failure_is_a_warning(self, ontology):
        result, checks = self._run(ontology, RuntimeError("boom"))
        assert result["status"] == "warning"
        assert "boom" in checks[0]["detail"]

    @pytest.mark.parametrize(
        "extra",
        [
            {"excluded_attributes": ["status"]},
            {"attribute_mappings": {"status": "missing"}},
            {"attribute_mappings": {}},
            {"rows": 0},
        ],
    )
    def test_no_query_when_there_is_nothing_to_check(self, ontology, extra):
        assert self._run(ontology, ["lost"], **extra)[1] == []
        assert self.queries == []
