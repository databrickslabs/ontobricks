"""Workspace HTML pages send an unloaded session straight Home.

Domain / Ontology / Knowledge Graph have no useful chrome without a domain
in session. The page routes share ``home_redirect_if_unloaded`` and answer
303 ``/`` instead of rendering an empty workspace.

Legacy ``/mapping/`` still guards unloaded sessions, then redirects into
Graph → Management → Mapping when a domain is loaded.
"""

from pathlib import Path

import pytest

from tests.units.api.test_ui_rendering import ensure_loaded_domain

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
DOMAIN_ROUTE = REPO_ROOT / "src/front/routes/domain.py"
ONTOLOGY_ROUTE = REPO_ROOT / "src/front/routes/ontology.py"
MAPPING_ROUTE = REPO_ROOT / "src/front/routes/mapping.py"
DTWIN_ROUTE = REPO_ROOT / "src/front/routes/dtwin.py"
DEPENDENCIES = REPO_ROOT / "src/front/fastapi/dependencies.py"

_WORKSPACE_PAGES = (
    "/domain/",
    "/ontology/",
    "/dtwin/",
)


class TestTheGuardLivesOnEveryWorkspacePage:
    @pytest.mark.parametrize(
        "route",
        [DOMAIN_ROUTE, ONTOLOGY_ROUTE, MAPPING_ROUTE, DTWIN_ROUTE],
    )
    def test_the_page_route_calls_the_shared_unloaded_guard(self, route):
        src = route.read_text(encoding="utf-8")
        assert "home_redirect_if_unloaded" in src

    def test_the_guard_sends_home_with_a_see_other(self):
        src = DEPENDENCIES.read_text(encoding="utf-8")
        start = src.index("def home_redirect_if_unloaded")
        body = src[start : start + 900]
        assert "WorkspacePresence.is_loaded(domain_session)" in body
        assert 'RedirectResponse("/", status_code=303)' in body


class TestAnUnloadedSessionNeverRendersAWorkspace:
    @pytest.mark.parametrize("path", _WORKSPACE_PAGES + ("/mapping/",))
    def test_get_redirects_home(self, client, path):
        response = client.get(path, follow_redirects=False)
        assert response.status_code == 303
        assert response.headers["location"] == "/"

    @pytest.mark.parametrize("path", _WORKSPACE_PAGES)
    def test_a_named_domain_still_renders_the_page(self, client, path):
        ensure_loaded_domain(client)
        response = client.get(path, follow_redirects=False)
        assert response.status_code == 200

    def test_legacy_mapping_redirects_into_graph(self, client):
        ensure_loaded_domain(client)
        response = client.get("/mapping/", follow_redirects=False)
        assert response.status_code == 303
        assert response.headers["location"].startswith("/dtwin/")

    def test_legacy_mapping_lands_on_the_prepare_tab(self, client):
        ensure_loaded_domain(client)
        response = client.get("/mapping/", follow_redirects=False)
        assert response.headers["location"] == "/dtwin/?section=sync&tab=build"

    @pytest.mark.parametrize(
        "legacy,target",
        [
            ("/mapping/?section=design", "/dtwin/?section=sync&tab=build"),
            ("/mapping/?section=design&tab=informations", "/dtwin/?section=sync&tab=build"),
            ("/mapping/?section=design&tab=visual", "/dtwin/?section=sync&tab=visual"),
            ("/mapping/?section=design&tab=list", "/dtwin/?section=sync&tab=list"),
            ("/mapping/?section=manual", "/dtwin/?section=sync&tab=list"),
            (
                "/mapping/?section=design&select=Customer&type=entity",
                "/dtwin/?section=sync&tab=visual&select=Customer&type=entity",
            ),
            ("/dtwin/?section=design", "/dtwin/?section=sync&tab=build"),
            ("/dtwin/?section=design&tab=list", "/dtwin/?section=sync&tab=list"),
            ("/dtwin/?section=manual", "/dtwin/?section=sync&tab=list"),
            ("/dtwin/?section=information", "/dtwin/?section=sync&tab=build"),
        ],
    )
    def test_legacy_mapping_deep_links_land_on_prepare(self, client, legacy, target):
        ensure_loaded_domain(client)
        response = client.get(legacy, follow_redirects=False)
        assert response.status_code == 303
        assert response.headers["location"] == target

    def test_a_current_prepare_url_is_not_redirected(self, client):
        ensure_loaded_domain(client)
        response = client.get("/dtwin/?section=sync&tab=visual", follow_redirects=False)
        assert response.status_code == 200
