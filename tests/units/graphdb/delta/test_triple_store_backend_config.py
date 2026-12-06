"""Tests for the per-domain graph backend resolution."""

from unittest.mock import MagicMock, patch

from back.core.helpers import effective_graph_query_table
from back.core.graphdb.GraphDBFactory import (
    GRAPH_BACKENDS,
    LAKEHOUSE_MATERIALIZATIONS,
    GraphDBFactory,
    normalize_graph_backend,
    normalize_lakehouse_materialization,
)

REGISTRY = {"catalog": "c", "schema": "s", "volume": "v"}


class TestGraphBackendVocabulary:
    def test_allowed_backends(self):
        assert set(GRAPH_BACKENDS) == {"lakebase", "databricks", "neo4j", "none"}

    def test_normalize_defaults_to_lakebase(self):
        assert normalize_graph_backend(None) == "lakebase"
        assert normalize_graph_backend("") == "lakebase"
        assert normalize_graph_backend("unknown") == "lakebase"

    def test_normalize_case_insensitive(self):
        assert normalize_graph_backend("  NEO4J ") == "neo4j"
        assert normalize_graph_backend("Databricks") == "databricks"


class TestPerDomainResolution:
    def _domain(self, backend):
        d = MagicMock()
        d.info = {"graph_backend": backend}
        return d

    def test_lakebase_builds_on_the_lakehouse_and_serves_from_lakebase(self):
        d = self._domain("lakebase")
        assert GraphDBFactory._resolve_triple_store_backend(d) == "databricks"
        assert GraphDBFactory._resolve_graph_engine(d) == "delta"
        assert GraphDBFactory.resolve_serve_target(d) == ("lakebase", {})

    def test_databricks_maps_to_delta_backend(self):
        d = self._domain("databricks")
        assert GraphDBFactory._resolve_triple_store_backend(d) == "databricks"

    def test_neo4j_builds_on_the_lakehouse_and_serves_from_neo4j(self):
        d = self._domain("neo4j")
        assert GraphDBFactory._resolve_triple_store_backend(d) == "databricks"
        assert GraphDBFactory._resolve_graph_engine(d) == "delta"
        assert GraphDBFactory.resolve_serve_target(d)[0] == "neo4j"

    def test_missing_defaults_to_the_lakehouse_build(self):
        d = MagicMock()
        d.info = {}
        assert GraphDBFactory._resolve_triple_store_backend(d) == "databricks"
        assert GraphDBFactory._resolve_graph_engine(d) == "delta"


class TestLakehouseMaterialization:
    """Prepare is virtual; only a served Lakehouse *table* makes ``…_data`` a copy."""

    def test_allowed_modes(self):
        assert set(LAKEHOUSE_MATERIALIZATIONS) == {"table", "view"}

    def test_normalize_defaults_to_view(self):
        assert normalize_lakehouse_materialization(None) == "view"
        assert normalize_lakehouse_materialization("") == "view"
        assert normalize_lakehouse_materialization("materialized") == "view"

    def test_normalize_case_insensitive(self):
        assert normalize_lakehouse_materialization(" TABLE ") == "table"

    def _domain(self, backend, materialization=None, **extra):
        d = MagicMock()
        d.info = {"graph_backend": backend, **extra}
        if materialization is not None:
            d.info["lakehouse_materialization"] = materialization
        return d

    def test_draft_lakehouse_is_always_virtual(self):
        d = self._domain("databricks", "table")
        assert GraphDBFactory.resolve_lakehouse_materialization(d) == "view"

    def test_served_lakehouse_table_is_a_copy(self):
        d = self._domain(
            "databricks", "table", status="PUBLISHED", serve_status="online"
        )
        assert GraphDBFactory.resolve_lakehouse_materialization(d) == "table"
        assert GraphDBFactory.resolve_serve_materialization(d) == "table"

    def test_served_lakehouse_view_stays_virtual(self):
        d = self._domain(
            "databricks", "view", status="PUBLISHED", serve_status="online"
        )
        assert GraphDBFactory.resolve_lakehouse_materialization(d) == "view"

    def test_other_backends_keep_the_data_virtual(self):
        for backend in ("lakebase", "neo4j"):
            d = self._domain(
                backend, "table", status="PUBLISHED", serve_status="online"
            )
            assert GraphDBFactory.resolve_lakehouse_materialization(d) == "view"


class TestEffectiveGraphQueryTable:
    def test_databricks_include_inferred_returns_graph_view_fqn(self):
        domain = MagicMock()
        domain.info = {"name": "Cust360"}
        domain.current_version = 5
        domain.delta = {"catalog": "benoit_cayla", "schema": "ontobricks"}
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.resolve_read_backend",
            return_value="databricks",
        ):
            table = effective_graph_query_table(domain, include_inferred=True)
        assert table == "benoit_cayla.ontobricks.triplestore_cust360_V5_graph"

    def test_databricks_exclude_inferred_returns_data_table_fqn(self):
        domain = MagicMock()
        domain.info = {"name": "Cust360"}
        domain.current_version = 5
        domain.delta = {"catalog": "benoit_cayla", "schema": "ontobricks"}
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.resolve_read_backend",
            return_value="databricks",
        ):
            table = effective_graph_query_table(domain, include_inferred=False)
        assert table == "benoit_cayla.ontobricks.triplestore_cust360_V5_data"

    def test_lakebase_returns_logical_graph_name(self):
        domain = MagicMock()
        domain.info = {"name": "Cust360"}
        domain.current_version = 5
        domain.delta = {}
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.resolve_read_backend",
            return_value="lakebase",
        ):
            table = effective_graph_query_table(domain)
        assert table == "Cust360_V5"
