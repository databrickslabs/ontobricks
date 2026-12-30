"""Build-plane / serve-plane routing of ``GraphDBFactory``."""

from unittest.mock import MagicMock, patch

import pytest

from back.core.graphdb.GraphDBFactory import GraphDBFactory


def _domain(**info):
    d = MagicMock()
    d.info = dict(info)
    return d


def _published(backend, **extra):
    return _domain(
        graph_backend=backend,
        status="PUBLISHED",
        serve_status="online",
        **extra,
    )


class TestBuildMode:
    @pytest.mark.parametrize(
        "info,expected",
        [
            ({"graph_backend": "lakebase"}, "view"),
            ({"graph_backend": "databricks", "lakehouse_materialization": "view"}, "view"),
            ({"graph_backend": "none"}, "none"),
            ({"build_mode": "view"}, "view"),
        ],
    )
    def test_resolve_build_mode(self, info, expected):
        assert GraphDBFactory.resolve_build_mode(_domain(**info)) == expected


class TestServeTarget:
    def test_legacy_neo4j_connection_becomes_an_override(self):
        d = _domain(graph_backend="neo4j", neo4j_connection="prod")
        backend, overrides = GraphDBFactory.resolve_serve_target(d)
        assert backend == "neo4j"
        assert overrides.get("connection") == "prod"

    def test_explicit_serve_config_wins(self):
        d = _domain(serve_config={"backend": "lakebase", "overrides": {"schema": "x"}})
        assert GraphDBFactory.resolve_serve_target(d) == ("lakebase", {"schema": "x"})


class TestExternalServing:
    def test_draft_never_reads_the_serve_store(self):
        d = _domain(graph_backend="lakebase", status="DRAFT")
        assert GraphDBFactory.serves_from_external_store(d) is False
        assert GraphDBFactory.resolve_read_backend(d) == "databricks"

    def test_published_online_reads_the_serve_store(self):
        d = _published("lakebase")
        assert GraphDBFactory.serves_from_external_store(d) is True
        assert GraphDBFactory.resolve_read_backend(d) == "lakebase"

    def test_refresh_in_progress_keeps_reading_the_serve_store(self):
        # A running refresh leaves the previous served snapshot in place; the
        # prepared Lakehouse graph is never read for a published version.
        d = _domain(graph_backend="neo4j", status="PUBLISHED", serve_status="serving")
        assert GraphDBFactory.serves_from_external_store(d) is True
        assert GraphDBFactory.resolve_read_backend(d) == "neo4j"

    def test_failed_refresh_keeps_reading_the_serve_store(self):
        d = _domain(graph_backend="neo4j", status="PUBLISHED", serve_status="failed")
        assert GraphDBFactory.resolve_read_backend(d) == "neo4j"

    def test_in_review_never_reads_the_serve_store(self):
        d = _domain(graph_backend="neo4j", status="IN-REVIEW", serve_status="serving")
        assert GraphDBFactory.serves_from_external_store(d) is False
        assert GraphDBFactory.resolve_read_backend(d) == "databricks"

    def test_is_published(self):
        assert GraphDBFactory.is_published(_domain(status="PUBLISHED")) is True
        assert GraphDBFactory.is_published(_domain(status="IN-REVIEW")) is False
        assert GraphDBFactory.is_published(_domain()) is False

    def test_legacy_published_row_counts_as_online(self):
        d = _domain(graph_backend="neo4j", status="PUBLISHED")
        assert GraphDBFactory.resolve_read_backend(d) == "neo4j"

    def test_lakehouse_backend_is_served_in_place(self):
        d = _published("databricks")
        assert GraphDBFactory.serves_from_external_store(d) is False
        assert GraphDBFactory.resolve_read_backend(d) == "databricks"

    def test_ontology_only_is_graphless(self):
        d = _published("none")
        assert GraphDBFactory.resolve_read_backend(d) == "none"


class TestPublishedReadsNeverFallBackToThePreparedGraph:
    def test_unavailable_serve_store_yields_no_store(self):
        f = GraphDBFactory()
        d = _published("lakebase")
        with patch.object(f, "get_serve_store", return_value=None), patch.object(
            f, "get_build_store"
        ) as build:
            assert f.create(d) is None
        build.assert_not_called()

    def test_published_reads_use_the_serve_store(self):
        f = GraphDBFactory()
        d = _published("neo4j")
        with patch.object(f, "get_serve_store", return_value="SERVE"), patch.object(
            f, "get_build_store"
        ) as build:
            assert f.create(d) == "SERVE"
        build.assert_not_called()

    def test_for_write_still_uses_the_lakehouse_build_store(self):
        f = GraphDBFactory()
        d = _published("lakebase")
        with patch.object(f, "get_build_store", return_value="BUILD") as build:
            assert f.create(d, for_write=True) == "BUILD"
        build.assert_called_once()

    def test_draft_reads_use_the_lakehouse_build_store(self):
        f = GraphDBFactory()
        d = _domain(graph_backend="lakebase", status="DRAFT")
        with patch.object(f, "get_build_store", return_value="BUILD"):
            assert f.create(d) == "BUILD"


class TestStores:
    def test_build_store_is_always_delta(self):
        f = GraphDBFactory()
        with patch.object(f, "create", return_value="S") as create:
            assert f.get_build_store(_domain(graph_backend="neo4j")) == "S"
        assert create.call_args.kwargs["engine"] == "delta"

    def test_serve_store_lakehouse_is_the_build_store(self):
        f = GraphDBFactory()
        d = _domain(graph_backend="databricks")
        with patch.object(f, "get_build_store", return_value="B") as build:
            assert f.get_serve_store(d) == "B"
        build.assert_called_once()

    def test_serve_store_none_is_none(self):
        assert GraphDBFactory().get_serve_store(_domain(graph_backend="none")) is None

    def test_serve_store_lakebase_applies_overrides(self):
        f = GraphDBFactory()
        d = _domain(
            serve_config={"backend": "lakebase", "overrides": {"schema": "ovr"}}
        )
        with patch.object(f, "_create_lakebase", return_value="LB") as create:
            assert f.get_serve_store(d) == "LB"
        assert create.call_args.kwargs["engine_config"]["schema"] == "ovr"

    def test_build_graphdb_is_none_for_ontology_only(self):
        assert GraphDBFactory.get_build_graphdb(_domain(graph_backend="none")) is None

    def test_build_graphdb_ignores_the_serve_target(self):
        d = _published("neo4j")
        with patch.object(GraphDBFactory, "get_build_store", return_value="B"):
            assert GraphDBFactory.get_build_graphdb(d) == "B"
