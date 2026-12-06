"""SQL and naming of the ``…_virtual`` view (referenced contexts' triples)."""

from types import SimpleNamespace

import pytest

from back.core.graphdb.delta import _table_naming
from back.core.graphdb.delta.materialize import (
    build_virtual_view_sql,
    ensure_virtual_view,
)

pytestmark = pytest.mark.unit

VIRTUAL = "c.s.triplestore_dom_V1_virtual"
SRC_A = {"graph_fqn": "c.s.src_a_graph", "class_uris": ["http://a/Customer"]}
SRC_B = {
    "graph_fqn": "c.s.src_b_graph",
    "class_uris": ["http://b/Site", "http://b/Plant"],
}


class TestBuildVirtualViewSql:
    def test_selects_the_triples_of_the_typed_subjects_only(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A])
        assert sql.startswith(f"CREATE OR REPLACE VIEW {VIRTUAL} AS ")
        assert "FROM c.s.src_a_graph g LEFT SEMI JOIN" in sql
        assert "object IN ('http://a/Customer')" in sql
        assert "rdf-syntax-ns#type" in sql

    def test_one_branch_per_source_context(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A, SRC_B])
        assert sql.count(" UNION ALL ") == 1
        assert "'http://b/Site', 'http://b/Plant'" in sql

    def test_literals_are_escaped(self):
        src = {"graph_fqn": "c.s.g", "class_uris": ["http://x/O'Hara"]}
        assert "O''Hara" in build_virtual_view_sql(VIRTUAL, [src])

    def test_rejects_an_unsafe_relation_name(self):
        with pytest.raises(ValueError):
            build_virtual_view_sql(
                VIRTUAL, [{"graph_fqn": "c.s.g; --", "class_uris": ["u"]}]
            )

    def test_needs_a_source_with_classes(self):
        with pytest.raises(ValueError):
            build_virtual_view_sql(VIRTUAL, [])
        with pytest.raises(ValueError):
            build_virtual_view_sql(VIRTUAL, [{"graph_fqn": "c.s.g", "class_uris": []}])


def test_ensure_runs_the_statement_on_the_client():
    calls = []
    client = SimpleNamespace(execute_statement=lambda sql: calls.append(sql) or True)
    ensure_virtual_view(client, VIRTUAL, [SRC_A])
    assert len(calls) == 1 and calls[0].startswith("CREATE OR REPLACE VIEW")


def test_the_view_is_a_managed_companion_next_to_the_gateway_view():
    domain = SimpleNamespace(
        info={"name": "dom"},
        current_version="1",
        delta={"catalog": "c", "schema": "s"},
    )
    name = _table_naming.virtual_view_fqn(domain)
    assert name.endswith("_virtual")
    assert name.lower() in _table_naming.managed_relation_fqns(domain)
    assert _table_naming.strip_graph_leaf_suffix(name.split(".")[-1]).endswith("V1")
