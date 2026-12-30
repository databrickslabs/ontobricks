"""Contracts for disabling Playground links and routes when context is not prepared."""

import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from back.objects.digitaltwin.cache.TwinStoreCache import is_context_prepared
from tests.units.api.test_ui_rendering import ensure_loaded_domain

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
BASE_HTML = REPO_ROOT / "src/front/templates/base.html"
WORKSPACE_MAP_HTML = (
    REPO_ROOT / "src/front/templates/partials/layout/_workspace_map_modal.html"
)
NAVBAR_JS = REPO_ROOT / "src/front/static/global/js/navbar.js"
QUERY_SYNC_JS = REPO_ROOT / "src/front/static/query/js/query-sync.js"
COMPONENTS_CSS = REPO_ROOT / "src/front/static/global/css/components.css"


def _fake_domain(*, last_build="", graph_backend="databricks", triplestore=None):
    return SimpleNamespace(
        info={"graph_backend": graph_backend, "last_build": last_build},
        last_build=last_build,
        triplestore=triplestore or {},
    )


class TestIsContextPrepared:
    def test_unprepared_when_no_last_build_and_no_cache(self):
        assert is_context_prepared(_fake_domain(last_build="")) is False

    def test_prepared_when_last_build_is_set(self):
        dom = _fake_domain(last_build="2026-12-17T10:00:00+00:00")
        assert is_context_prepared(dom) is True

    def test_graphless_is_never_prepared(self):
        dom = _fake_domain(
            last_build="2026-12-17T10:00:00+00:00", graph_backend="none"
        )
        assert is_context_prepared(dom) is False

    def test_cached_status_false_overrides_last_build(self):
        dom = _fake_domain(
            last_build="2026-12-17T10:00:00+00:00",
            triplestore={
                "stats": {
                    "status": {"has_data": False, "_ts": time.time()},
                }
            },
        )
        assert is_context_prepared(dom) is False

    def test_cached_status_true_overrides_empty_last_build(self):
        dom = _fake_domain(
            last_build="",
            triplestore={
                "stats": {
                    "status": {"has_data": True, "_ts": time.time()},
                }
            },
        )
        assert is_context_prepared(dom) is True


class TestUnpreparedPlaygroundRoutesRedirectToPrepare:
    @pytest.mark.parametrize(
        "path",
        [
            "/dtwin/",
            "/dtwin/?section=home",
            "/dtwin/?section=sigmagraph",
            "/dtwin/?section=graphql",
            "/dtwin/?section=chat",
            "/dtwin/?section=insight",
            "/intelligence/",
            "/intelligence/?section=analytics",
            "/intelligence/?section=cohorts",
            "/intelligence/?section=scenarios",
        ],
    )
    def test_playground_routes_redirect_to_prepare_when_unprepared(
        self, client, path
    ):
        ensure_loaded_domain(client, prepared=False)
        resp = client.get(path, follow_redirects=False)
        assert resp.status_code == 303
        assert resp.headers["location"] == "/dtwin/?section=sync&tab=build"

    def test_prepare_section_stays_accessible_when_unprepared(self, client):
        ensure_loaded_domain(client, prepared=False)
        resp = client.get("/dtwin/?section=sync&tab=build", follow_redirects=False)
        assert resp.status_code == 200

    def test_dtwin_redirect_preserves_open_query_param(self, client):
        ensure_loaded_domain(client, prepared=False)
        resp = client.get("/dtwin/?open=automap", follow_redirects=False)
        assert resp.status_code == 303
        assert resp.headers["location"] == "/dtwin/?section=sync&tab=build&open=automap"

    def test_navbar_state_exposes_is_prepared_flag(self, client):
        ensure_loaded_domain(client, prepared=False)
        resp = client.get("/navbar/state")
        assert resp.status_code == 200
        assert resp.json()["domain"]["info"]["is_prepared"] is False

        ensure_loaded_domain(client, prepared=True)
        resp = client.get("/navbar/state")
        assert resp.status_code == 200
        assert resp.json()["domain"]["info"]["is_prepared"] is True


class TestFrontendPreparedGateContract:
    def test_navbar_gates_playground_links_on_is_prepared(self):
        js = NAVBAR_JS.read_text(encoding="utf-8")
        assert "data.info.is_prepared" in js
        assert "function updateMenusForGraphBackend(backend, isPrepared = true)" in js
        assert "window.updateMenusForPreparedStatus" in js

    def test_app_switcher_and_workspace_map_mark_playground_links(self):
        base = BASE_HTML.read_text(encoding="utf-8")
        assert 'class="ob-app-switcher-item nav-requires-graph"' in base
        modal = WORKSPACE_MAP_HTML.read_text(encoding="utf-8")
        assert "menu.id in ['digitaltwin', 'intelligence'] %} nav-requires-graph" in modal

    def test_workspace_map_item_has_disabled_styling(self):
        css = COMPONENTS_CSS.read_text(encoding="utf-8")
        assert ".ob-workspace-map-item.nav-disabled" in css

    def test_query_sync_notifies_navbar_when_prepared_state_updates(self):
        js = QUERY_SYNC_JS.read_text(encoding="utf-8")
        assert "window.updateMenusForPreparedStatus(tripleStoreHasData)" in js
