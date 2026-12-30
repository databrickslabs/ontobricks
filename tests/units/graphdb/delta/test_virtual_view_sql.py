"""SQL and naming of the ``…_virtual`` view (referenced contexts' attributes)."""

from types import SimpleNamespace

import pytest

from back.core.graphdb.delta import _table_naming
from back.core.graphdb.delta.materialize import (
    build_asserted_view_sql,
    build_union_view_sql,
    build_virtual_placeholder_sql,
    build_virtual_view_sql,
    ensure_virtual_placeholder,
    ensure_virtual_view,
)

pytestmark = pytest.mark.unit

VIRTUAL = "c.s.triplestore_dom_V1_virtual"
SRC_A = {
    "source": "Sales",
    "data_fqn": "c.s.sales_V1_data",
    "overrides_fqn": "c.s.sales_V1_overrides",
    "class_uris": ["http://a/Customer"],
}
SRC_B = {
    "source": "Stock",
    "data_fqn": "c.s.stock_V2_data",
    "overrides_fqn": "c.s.stock_V2_overrides",
    "class_uris": ["http://b/Site", "http://b/Plant"],
}


class TestBuildVirtualViewSql:
    def test_reads_the_source_physical_relations_not_its_graph(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A])
        assert sql.startswith(f"CREATE OR REPLACE VIEW {VIRTUAL} AS ")
        assert "FROM c.s.sales_V1_data" in sql
        assert "FROM c.s.sales_V1_overrides" in sql
        # Never the source's ``…_graph``: it includes its own virtual branch, so
        # two contexts referencing each other would make a view cycle.
        assert "_graph" not in sql

    def test_keeps_the_triples_of_the_typed_subjects_only(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A])
        assert "LEFT SEMI JOIN" in sql
        assert "t0.object IN ('http://a/Customer')" in sql

    def test_keeps_literal_attributes_and_drops_relationships(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A])
        assert "NOT (g.object LIKE 'http://%' OR g.object LIKE 'https://%')" in sql

    def test_keeps_type_and_label_from_source(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A])
        assert "g.predicate = 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type'" in sql
        assert "g.predicate NOT IN" not in sql

    def test_applies_the_source_overrides_adds_and_dels(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A])
        assert "op = 'add'" in sql
        assert "LEFT ANTI JOIN" in sql
        assert "op = 'del'" in sql

    def test_one_branch_per_source_context(self):
        sql = build_virtual_view_sql(VIRTUAL, [SRC_A, SRC_B])
        assert "FROM c.s.sales_V1_data" in sql
        assert "FROM c.s.stock_V2_data" in sql
        # Top-level union: the two branches, not the inner set operations.
        head = sql.split(" AS ", 1)[1]
        assert head.count(" UNION ALL SELECT g.subject") == 1
        assert "'http://b/Site', 'http://b/Plant'" in sql

    def test_literals_are_escaped(self):
        src = dict(SRC_A, class_uris=["http://x/O'Hara"])
        assert "O''Hara" in build_virtual_view_sql(VIRTUAL, [src])

    def test_rejects_an_unsafe_relation_name(self):
        with pytest.raises(Exception):
            build_virtual_view_sql(VIRTUAL, [dict(SRC_A, data_fqn="c.s.d; --")])

    def test_no_source_yields_the_empty_placeholder(self):
        sql = build_virtual_view_sql(VIRTUAL, [])
        assert sql == build_virtual_placeholder_sql(VIRTUAL, replace=True)
        assert "LIMIT 0" in sql

    def test_a_source_without_classes_is_ignored(self):
        sql = build_virtual_view_sql(VIRTUAL, [dict(SRC_A, class_uris=[])])
        assert "LIMIT 0" in sql


class TestPlaceholder:
    def test_replace_form_is_used_when_linking(self):
        sql = build_virtual_placeholder_sql(VIRTUAL, replace=True)
        assert sql.startswith(f"CREATE OR REPLACE VIEW {VIRTUAL} AS SELECT")

    def test_keep_form_never_overwrites_an_existing_view(self):
        sql = build_virtual_placeholder_sql(VIRTUAL, replace=False)
        assert sql.startswith(f"CREATE VIEW IF NOT EXISTS {VIRTUAL} AS SELECT")

    def test_the_placeholder_has_the_three_graph_columns(self):
        sql = build_virtual_placeholder_sql(VIRTUAL, replace=False)
        for column in ("subject", "predicate", "object"):
            assert f"AS {column}" in sql

    def test_ensure_placeholder_runs_the_keep_form(self):
        from unittest.mock import MagicMock

        client = MagicMock()
        ensure_virtual_placeholder(client, VIRTUAL)
        sql = client.execute_statement.call_args[0][0]
        assert "CREATE VIEW IF NOT EXISTS" in sql


def test_ensure_runs_the_statement_on_the_client():
    from unittest.mock import MagicMock

    client = MagicMock()
    ensure_virtual_view(client, VIRTUAL, [SRC_A])
    sql = client.execute_statement.call_args[0][0]
    assert sql.startswith("CREATE OR REPLACE VIEW")
    assert "FROM c.s.sales_V1_data" in sql


def test_graph_and_asserted_views_both_read_the_virtual_view():
    graph = build_union_view_sql(
        "c.s.g", "c.s.d", "c.s.o", VIRTUAL
    )
    asserted = build_asserted_view_sql("c.s.a", "c.s.d", "c.s.o", VIRTUAL)
    assert f"FROM {VIRTUAL}" in graph
    assert f"FROM {VIRTUAL}" in asserted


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


class TestVirtualRelations:
    """Relationships between two virtual entities are part of the prepared view."""

    def _source(self, **extra):
        return {**SRC_A, "data_ns": "http://tgt.org/onto/", **extra}

    def test_relation_between_two_virtual_entities_is_kept(self):
        sql = build_virtual_view_sql(VIRTUAL, [self._source()])
        # The relation branch joins the object on the typed virtual subjects too.
        assert sql.count("LEFT SEMI JOIN") == 3
        assert "tob ON r.object = tob.subject" in sql


    def test_predicates_of_relations_are_rewritten_into_the_local_namespace(self):
        sql = build_virtual_view_sql(VIRTUAL, [self._source()])
        assert sql.count("CONCAT('http://tgt.org/onto/', REGEXP_EXTRACT(r.predicate") == 1
        assert sql.count("CONCAT('http://tgt.org/onto/', REGEXP_EXTRACT(g.predicate") == 1



class TestInstancePrefixes:
    """With the ``importedFrom`` snapshot, the source is read once, filtered by IRI prefix."""

    PREFIXES = ["http://a/data/Customer/", "http://a/data/Contract/"]

    def _sql(self, **extra):
        src = {**SRC_A, "data_ns": "http://tgt.org/onto/", "instance_prefixes": self.PREFIXES}
        return build_virtual_view_sql(VIRTUAL, [{**src, **extra}])

    def test_the_source_graph_is_read_once(self):
        sql = self._sql()
        assert sql.count("FROM c.s.sales_V1_data") == 1
        assert "LEFT SEMI JOIN" not in sql
        assert "t0.object IN" not in sql

    def test_subjects_are_filtered_by_exact_prefix(self):
        sql = self._sql()
        assert "SUBSTRING(g.subject, 1, 23) = 'http://a/data/Customer/'" in sql
        assert "SUBSTRING(g.subject, 1, 23) = 'http://a/data/Contract/'" in sql
        assert "LIKE 'http://a/data" not in sql

    def test_literals_and_relations_to_another_virtual_entity_are_kept(self):
        sql = self._sql()
        assert "NOT (g.object LIKE 'http://%' OR g.object LIKE 'https://%') OR (" in sql
        assert "SUBSTRING(g.object, 1, 23) = 'http://a/data/Customer/'" in sql

    def test_type_and_label_are_kept_without_rewriting_their_predicates(self):
        sql = self._sql()
        assert "g.predicate = 'http://www.w3.org/1999/02/22-rdf-syntax-ns#type'" in sql
        assert "g.predicate NOT IN" not in sql
        assert (
            "CASE WHEN g.predicate IN ("
            "'http://www.w3.org/1999/02/22-rdf-syntax-ns#type', "
            "'http://www.w3.org/2000/01/rdf-schema#label') "
            "THEN g.predicate ELSE"
        ) in sql

    def test_predicates_are_rewritten_into_the_local_namespace(self):
        assert "CONCAT('http://tgt.org/onto/', REGEXP_EXTRACT(g.predicate" in self._sql()

    def test_prefixes_are_escaped(self):
        assert "o''hara/" in self._sql(instance_prefixes=["http://a/o'hara/"])

    def test_without_prefixes_the_typed_join_is_used(self):
        assert "LEFT SEMI JOIN" in self._sql(instance_prefixes=[])
