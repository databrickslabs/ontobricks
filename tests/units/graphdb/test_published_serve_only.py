"""A PUBLISHED version reads from its serve backend only.

The prepared Lakehouse graph is not reachable for reads once published, and the
graph-compute actions (data quality, business rules) are refused.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from back.core.errors import ConflictError, ValidationError
from back.objects.digitaltwin.TwinGraphAccess import TwinGraphAccess
from back.objects.digitaltwin.cache.TwinStoreCache import TwinStoreCache

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
FRONT = REPO_ROOT / "src/front"


def _domain(**info):
    return SimpleNamespace(
        info=dict(info), triplestore={}, save=MagicMock(), last_build="", last_update=""
    )


def _published(backend):
    return _domain(graph_backend=backend, status="PUBLISHED", serve_status="online")


class TestAssertNotPublished:
    def test_published_is_refused(self):
        with pytest.raises(ConflictError, match="Data quality"):
            TwinGraphAccess.assert_not_published(_published("lakebase"), "Data quality")

    def test_published_lakehouse_is_refused_too(self):
        with pytest.raises(ConflictError, match="Business rules"):
            TwinGraphAccess.assert_not_published(
                _published("databricks"), "Business rules"
            )

    @pytest.mark.parametrize("status", ["DRAFT", "IN-REVIEW"])
    def test_unpublished_is_allowed(self, status):
        TwinGraphAccess.assert_not_published(
            _domain(graph_backend="lakebase", status=status), "Data quality"
        )


class TestSandboxNeedsTheLakehouse:
    def test_sandbox_is_refused_when_served_externally(self):
        with pytest.raises(ValidationError, match="Lakehouse"):
            TwinGraphAccess.graph_query_table(
                _published("neo4j"), MagicMock(), None, simulation_id="s1abc"
            )


class TestCacheIsBoundToTheReadBackend:
    def test_entry_computed_on_the_prepared_graph_is_dropped_once_published(self):
        domain = _domain(graph_backend="lakebase", status="DRAFT")
        TwinStoreCache(domain).set_ts_cache("stats", {"total": 3})
        assert TwinStoreCache(domain).get_ts_cache("stats") == {"total": 3}

        domain.info.update(status="PUBLISHED", serve_status="online")
        assert TwinStoreCache(domain).get_ts_cache("stats") is None

    def test_entry_computed_on_the_serve_backend_is_kept(self):
        domain = _published("lakebase")
        TwinStoreCache(domain).set_ts_cache("stats", {"total": 3})
        assert TwinStoreCache(domain).get_ts_cache("stats") == {"total": 3}


class TestExecuteServed:
    def test_sparql_runs_on_the_served_graph(self, monkeypatch):
        import importlib

        mod = importlib.import_module(
            "back.objects.digitaltwin.query.TwinSandboxSparql"
        )
        store = MagicMock()
        store.paginated_count.return_value = 1
        store.paginated_triples.return_value = [
            {"subject": "http://ex/p1", "predicate": "http://ex/score", "object": "4"}
        ]
        monkeypatch.setattr(mod, "get_graphdb", lambda *a, **k: store)
        monkeypatch.setattr(
            mod.TwinGraphAccess, "graph_query_table", lambda *a, **k: "Graph_V1"
        )
        out = mod.TwinSandboxSparql(_published("lakebase"), MagicMock()).execute_served(
            "SELECT ?s WHERE { ?s ?p ?o }", 10
        )
        assert out["engine"] == "served"
        assert out["count"] == 1
        store.paginated_count.assert_called_once_with("Graph_V1", [])


class TestMenuAndTemplates:
    def _items(self):
        menus = {
            m["id"]: m
            for m in json.loads(
                (FRONT / "config/menu_config.json").read_text(encoding="utf-8")
            )["menus"]
        }
        return {
            i["id"]: i for g in menus["digitaltwin"]["groups"] for i in g["items"]
        }

    def test_data_quality_and_business_rules_are_disabled_when_published(self):
        items = self._items()
        assert items["dataquality"]["disabled_when_published"] is True
        assert items["reasoning"]["disabled_when_published"] is True

    @pytest.mark.parametrize("item", ["sigmagraph", "graphql", "chat", "insight"])
    def test_read_sections_stay_available(self, item):
        assert not self._items()[item].get("disabled_when_published")

    def test_sidebar_and_home_tiles_render_the_disabled_class(self):
        for partial in ("_sidebar_nav.html", "_workspace_home.html"):
            html = (FRONT / "templates/partials/layout" / partial).read_text(
                encoding="utf-8"
            )
            assert "disabled-when-published" in html

    def test_published_state_reaches_the_page_and_the_status_check(self):
        page = (FRONT / "templates/dtwin.html").read_text(encoding="utf-8")
        assert "window.OB.versionPublished" in page
        assert "'version-published'" in page
        check = (FRONT / "static/global/js/version-check.js").read_text(
            encoding="utf-8"
        )
        assert "version-published" in check

    def test_explorer_drops_rules_and_quality_when_published(self):
        loaders = (FRONT / "static/query/js/query-loaders.js").read_text(
            encoding="utf-8"
        )
        assert "window.OB.versionPublished" in loaders
        assert "published ? []" in loaders

    def test_badge_names_the_serve_backend_when_published(self):
        sync = (FRONT / "static/query/js/query-sync.js").read_text(encoding="utf-8")
        key = sync.split("function _kgBackendKey()", 1)[1].split("function ", 1)[0]
        assert "versionPublished" in key
        assert "readBackend" in key
        assert key.index("readBackend") < key.index("__TRIPLESTORE_CONFIG")

    def test_graph_source_picker_is_hidden_and_pinned_when_published(self):
        partial = (
            FRONT / "templates/partials/dtwin/_kg_graph_source.html"
        ).read_text(encoding="utf-8")
        assert "kg-graph-source-wrap" in partial
        css = (FRONT / "static/query/css/query-sigmagraph.css").read_text(
            encoding="utf-8"
        )
        assert "body.version-published .kg-graph-source-wrap" in css
        js = (FRONT / "static/query/js/query-graph-source.js").read_text(
            encoding="utf-8"
        )
        current = js.split("function current()", 1)[1].split("function payload", 1)[0]
        assert "published()" in current
        assert "parse(LIVE_INFERRED)" in current
        populate = js.split("async function populate(", 1)[1].split(
            "function onSelectChange", 1
        )[0]
        assert populate.index("published()") < populate.index("/simulation/list")
