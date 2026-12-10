"""ServePlan: preview of the objects the next Serve creates, per backend."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from back.core.graphdb.GraphDBFactory import GraphDBFactory
from back.core.graphdb.serve import ServePlan

pytestmark = pytest.mark.unit


def _domain(backend, overrides=None, *, cache=True, name="Sales", version="1"):
    info = {
        "name": name,
        "serve_config": {"backend": backend, "overrides": overrides or {}},
        "graph_cache_enabled": cache,
    }
    return SimpleNamespace(
        info=info, current_version=version, delta={"catalog": "main", "schema": "reg"}
    )


def _plan(domain, global_cfg=None):
    with patch.object(
        GraphDBFactory, "_resolve_graph_engine_config", return_value=global_cfg or {}
    ):
        return ServePlan.for_domain(domain, SimpleNamespace())


def _group(plan, key):
    return next(g for g in plan["groups"] if g["key"] == key)


def _names(group):
    return [i["name"] for i in group["items"]]


def test_ontology_only_creates_nothing():
    plan = _plan(_domain("none"))
    assert plan["groups"] == []
    assert "ontology-only" in plan["message"]


def test_lakehouse_in_place_without_cache_creates_nothing():
    plan = _plan(_domain("lakehouse", cache=False))
    assert plan["backend"] == "lakehouse"
    assert plan["groups"] == []
    assert "in place" in plan["message"]


def test_lakehouse_lists_search_cache_companions_in_unity_catalog():
    group = _group(_plan(_domain("lakehouse")), "unity_catalog")
    assert group["location"] == "main.reg"
    names = _names(group)
    assert "triplestore_sales_V1_adj_out" in names
    assert "triplestore_sales_V1_entity_search_asserted" in names
    assert "triplestore_sales_V1_data" not in names  # virtual unless materialized


def test_lakehouse_table_materialization_adds_the_data_table():
    plan = _plan(_domain("lakehouse", {"materialization": "table"}, cache=False))
    item = _group(plan, "unity_catalog")["items"][0]
    assert (item["kind"], item["name"]) == ("table", "triplestore_sales_V1_data")


def test_search_cache_override_beats_the_domain_switch():
    plan = _plan(_domain("lakehouse", {"search_cache": "false"}, cache=True))
    assert plan["groups"] == []


def test_lakebase_app_managed_creates_pivot_served_table_views_and_companions():
    plan = _plan(_domain("lakebase", {"schema": "graph"}))
    uc = _group(plan, "unity_catalog")
    assert _names(uc) == ["triplestore_sales_V1_served"]
    pg = _group(plan, "postgres")
    assert pg["location"] == "graph"
    kinds = {i["name"]: i["kind"] for i in pg["items"]}
    assert kinds["sales_v1_sync"] == "table"
    assert kinds["sales_v1"] == "view"
    assert kinds["sales_v1_asserted"] == "view"
    assert "sales_v1_adj_out" in kinds
    # Views come right after the served table, before the search cache.
    assert _names(pg)[:3] == ["sales_v1_sync", "sales_v1", "sales_v1_asserted"]


def test_lakebase_managed_synced_registers_a_synced_table_in_unity_catalog():
    plan = _plan(
        _domain("lakebase", {"schema": "graph", "sync_mode": "managed_synced"}, cache=False)
    )
    uc = _group(plan, "unity_catalog")
    assert [(i["kind"], i["name"]) for i in uc["items"]] == [
        ("table", "triplestore_sales_V1_served"),
        ("sync", "main.graph.sales_v1_sync"),
    ]
    pg = _group(plan, "postgres")
    assert [i["name"] for i in pg["items"]] == ["sales_v1_sync", "sales_v1", "sales_v1_asserted"]
    assert pg["items"][0]["detail"] == "Synced from Unity Catalog"


def test_neo4j_creates_the_pivot_and_the_graph_in_the_chosen_database():
    domain = _domain("neo4j", {"connection": "aura", "database": "sales"})
    plan = _plan(domain)
    assert _names(_group(plan, "unity_catalog")) == ["triplestore_sales_V1_served"]
    neo = _group(plan, "neo4j")
    assert neo["location"] == "sales"
    assert [(i["kind"], i["name"]) for i in neo["items"]] == [("graph", "Sales_V1")]
    assert "aura" in neo["items"][0]["detail"]


def test_neo4j_database_falls_back_to_the_connection_profile():
    cfg = {"neo4j": {"connections": [{"name": "aura", "uri": "neo4j+s://x", "database": "prod"}]}}
    plan = _plan(_domain("neo4j", {"connection": "aura"}), cfg)
    assert _group(plan, "neo4j")["location"] == "prod"
