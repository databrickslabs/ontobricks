"""
Layer 1 UI Tests -- HTML Rendering Verification

Fetches each page via the Starlette TestClient and parses HTML with the
stdlib html.parser to verify DOM expectations (no third-party HTML parser).
"""

from __future__ import annotations

import re
from html.parser import HTMLParser
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pytest


class _TagCollector(HTMLParser):
    """Collect opening tags as (name, attrs_dict); attrs lowercased by parser."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.tags: List[Tuple[str, Dict[str, str]]] = []

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        d: Dict[str, str] = {}
        for k, v in attrs:
            d[k] = v if v is not None else ""
        self.tags.append((tag, d))


_WORKSPACE_PAGE_PREFIXES = (
    "/semantic",
    "/ontology",
    "/mapping",
    "/domain",
    "/dtwin",
    "/intelligence",
)


def _stamp_session_last_build(client, value: str) -> None:
    """Set ``domain.last_build`` in the active FileSessionMiddleware session."""
    from back.objects.session.FileSessionMiddleware import FileSessionMiddleware

    sid = next(iter(client.cookies.values()), None)
    if not sid:
        return
    mw = getattr(client.app, "middleware_stack", None)
    while mw is not None:
        if isinstance(mw, FileSessionMiddleware):
            data = mw._load_session(sid)
            data.setdefault("domain_data", {}).setdefault("domain", {})[
                "last_build"
            ] = value
            mw._save_session(sid, data)
            return
        mw = getattr(mw, "app", None)


def ensure_loaded_domain(client, *, prepared: bool = True) -> None:
    """Give the test session a named domain so workspace HTML pages render."""
    if not getattr(client, "_ob_workspace_domain_seeded", False):
        resp = client.post("/domain/info", json={"name": "TestDomain"})
        assert resp.status_code == 200, resp.text
        client._ob_workspace_domain_seeded = True
    _stamp_session_last_build(
        client, "2026-12-17T00:00:00+00:00" if prepared else ""
    )


def _is_workspace_page(path: str) -> bool:
    route = path.split("?", 1)[0]
    return any(
        route == prefix or route.startswith(prefix + "/")
        for prefix in _WORKSPACE_PAGE_PREFIXES
    )


def _html(client, path: str) -> str:
    if _is_workspace_page(path):
        ensure_loaded_domain(client)
    resp = client.get(path, headers={"accept": "text/html"})
    assert resp.status_code == 200, f"GET {path} returned {resp.status_code}"
    return resp.text


def _tags(html: str) -> List[Tuple[str, Dict[str, str]]]:
    p = _TagCollector()
    p.feed(html)
    return p.tags


def _class_tokens(cls: str) -> List[str]:
    return [x for x in cls.split() if x]


def _has_class(attrs: Dict[str, str], name: str) -> bool:
    cls = attrs.get("class", "")
    return name in _class_tokens(cls)


def _find(
    tags: List[Tuple[str, Dict[str, str]]],
    tag: Optional[str] = None,
    id_: Optional[str] = None,
    class_: Optional[str] = None,
    attr: Optional[Tuple[str, str]] = None,
) -> Optional[Dict[str, str]]:
    aname, aval = attr if attr else (None, None)
    for t, a in tags:
        if tag is not None and t != tag:
            continue
        if id_ is not None and a.get("id") != id_:
            continue
        if class_ is not None and not _has_class(a, class_):
            continue
        if aname is not None and a.get(aname) != aval:
            continue
        return a
    return None


def _script_srcs(html: str) -> List[str]:
    return re.findall(r'<script[^>]+src=["\']([^"\']+)["\']', html, flags=re.I)


def _title_text(html: str) -> str:
    m = re.search(r"<title[^>]*>(.*?)</title>", html, flags=re.I | re.S)
    return (m.group(1).strip() if m else "") or ""


# =====================================================
# BASE TEMPLATE (shared across all pages)
# =====================================================


class TestBaseTemplate:
    """Verify elements inherited from base.html on every page."""

    @pytest.mark.parametrize(
        "path",
        ["/", "/settings", "/ontology", "/mapping", "/domain", "/dtwin/", "/about"],
    )
    def test_has_navbar(self, client, path):
        html = _html(client, path)
        assert _find(_tags(html), tag="nav", class_="navbar") is not None

    @pytest.mark.parametrize(
        "path",
        ["/", "/settings", "/ontology", "/mapping", "/domain", "/dtwin/", "/about"],
    )
    def test_has_brand_link(self, client, path):
        html = _html(client, path)
        tags = _tags(html)
        brand = _find(tags, tag="a", class_="navbar-brand")
        assert brand is not None
        assert brand.get("href") == "/"
        logo = _find(tags, tag="img", id_="brandLogoImg")
        assert logo is not None
        assert "data-brand-icon" in logo
        assert 'data-brand-title' in html

    @pytest.mark.parametrize("path", ["/", "/settings", "/ontology"])
    def test_has_notification_container(self, client, path):
        html = _html(client, path)
        assert _find(_tags(html), id_="activityCenterDropdown") is not None
        assert _find(_tags(html), id_="notifCenterList") is not None

    @pytest.mark.parametrize("path", ["/", "/settings", "/ontology"])
    def test_bootstrap_script_loaded(self, client, path):
        html = _html(client, path)
        assert any("bootstrap" in src for src in _script_srcs(html))

    @pytest.mark.parametrize("path", ["/", "/ontology"])
    def test_utils_js_loaded(self, client, path):
        html = _html(client, path)
        assert any("utils.js" in src for src in _script_srcs(html))

    @pytest.mark.parametrize("path", ["/", "/domain"])
    def test_review_modals_assets_loaded(self, client, path):
        """Shared review comment/chat popups must be available on every page."""
        html = _html(client, path)
        assert any("review-modals.js" in src for src in _script_srcs(html))
        assert "review-modals.css" in html

    def test_navbar_uses_l2_domain_context_trigger(self, client):
        """Domain L1 item is replaced by the level-2 context trigger contract."""
        html = _html(client, "/")
        tags = _tags(html)

        assert _find(tags, id_="domainL1NavItem") is None
        context_trigger = _find(tags, id_="domainContextTrigger")
        assert context_trigger is not None
        trigger_match = re.search(
            r'<a\b[^>]*id="domainContextTrigger"[^>]*>(.*?)</a>',
            html,
            flags=re.DOTALL,
        )
        assert trigger_match is not None
        trigger_html = trigger_match.group(1)
        assert 'id="currentDomainName"' in trigger_html

        # The Registry navbar icon was removed: Home is the Registry.
        assert _find(tags, id_="registryModalToggle") is None

    def test_subnav_has_app_switcher_instead_of_workspace_dropdowns(self, client):
        """L2 workspace dropdowns are gone; the app switcher owns Context→Intelligence."""
        html = _html(client, "/")
        tags = _tags(html)
        assert _find(tags, id_="obAppSwitcher") is not None
        assert _find(tags, id_="subnavDomainDropdown") is None
        assert _find(tags, id_="subnavKgDropdown") is None
        assert _find(tags, id_="subnavOntologyDropdown") is None
        assert _find(tags, id_="subnavSimDropdown") is None
        assert _find(tags, id_="subnavMappingDropdown") is None
        routes = {
            t[1].get("data-subnav-route")
            for t in tags
            if t[0] == "a" and t[1].get("data-subnav-route")
        }
        assert "/domain/" in routes
        assert "/ontology/" in routes
        assert "/dtwin/" in routes
        assert "/intelligence/" not in routes

    def test_subnav_has_mutually_exclusive_workspace_and_settings_slots(self, client):
        html = _html(client, "/")
        tags = _tags(html)
        assert _find(tags, tag="nav", id_="obSubnav") is not None
        assert _find(tags, id_="domainWorkspaceSubnavNav") is None
        assert _find(tags, id_="settingsDomainReturnNav") is not None
        assert _find(tags, id_="obAppSwitcher") is not None
        settings_return_link = _find(tags, tag="a", id_="settingsDomainReturnLink")
        assert settings_return_link is not None
        assert settings_return_link.get("href") == "/domain/"
        assert settings_return_link.get("title") == "Back to context"
        assert settings_return_link.get("aria-label") == "Back to context"

    def test_navbar_has_ontology_link_under_domain(self, client):
        """Ontology remains reachable via the L2 app switcher."""
        html = _html(client, "/")
        assert "/ontology/" in html

    def test_navbar_has_graph_mapping_links(self, client):
        """Mapping lives in Prepare (/dtwin/?section=sync), not a top-level menu or sidebar item."""
        html = _html(client, "/dtwin/")
        assert _find(_tags(html), id_="sync-section") is not None
        assert 'data-section="design"' not in html
        assert 'id="subnavMappingDropdown"' not in html
        home = _html(client, "/")
        assert 'id="subnavMappingDropdown"' not in home

    def test_navbar_has_settings_link(self, client):
        """Settings is reached from the User dropdown (admin-only), not the L1 gear."""
        html = _html(client, "/")
        assert _find(_tags(html), id_="navSettingsLink") is not None
        assert 'id="navSettingsLink"' in html
        assert "settingsGearDropdown" not in html

    def test_navbar_has_no_warehouse_status(self, client):
        """SQL Warehouse status lives in Settings, not the top navbar."""
        html = _html(client, "/")
        assert _find(_tags(html), id_="warehouseStatusLink") is None
        assert "ob-warehouse-status-icon" not in html

    def test_navbar_has_task_tracker(self, client):
        html = _html(client, "/")
        assert _find(_tags(html), id_="activityCenterToggle") is not None
        assert _find(_tags(html), id_="taskTrackerList") is not None


# =====================================================
# HOME PAGE
# =====================================================


class TestHomePage:
    def test_title_contains_home(self, client):
        html = _html(client, "/")
        title = _title_text(html)
        assert "Home" in title or "OntoBricks" in title

    def test_hero_section(self, client):
        html = _html(client, "/")
        assert _find(_tags(html), class_="home-hero") is not None
        assert "OntoBricks" in html

    def test_kpi_band_moved_off_home(self, client):
        """The current-domain KPI / health band now lives on Domain →
        Information; the Home page no longer renders it."""
        html = _html(client, "/")
        assert _find(_tags(html), id_="sessionPanel") is None
        assert _find(_tags(html), id_="homeDomainName") is None
        assert _find(_tags(html), id_="kpiEntities") is None

    def test_registry_tabs_replace_the_gateway(self, client):
        html = _html(client, "/")
        assert _find(_tags(html), id_="domainGateway") is None
        assert _find(_tags(html), id_="homeTabs") is not None
        assert _find(_tags(html), id_="registryDomainsSection") is not None

    def test_no_quick_links(self, client):
        """Settings / About quick links were removed from the Home page."""
        html = _html(client, "/")
        tags = _tags(html)
        hrefs = [
            a.get("href", "")
            for t, a in tags
            if t == "a" and _has_class(a, "quick-link-sm")
        ]
        assert "/settings" not in hrefs
        assert "/about" not in hrefs

    def test_tab_order_contexts_my_tasks_with_bridges_canvas_below(self, client):
        """Tiles are Contexts then My tasks; Bridges is a canvas under them, not a tab."""
        html = _html(client, "/")
        browse = html.index('data-home-section="domains"')
        tasks = html.index('data-home-section="tasks"')
        assert browse < tasks
        assert 'data-home-section="bridges"' not in html
        assert html.index('id="homeTabs"') < html.index('id="homeBridges"')
        assert 'id="bridgesLoading"' in html
        assert "homeTasksContainer" in html


# =====================================================
# SETTINGS PAGE
# =====================================================


class TestSettingsPage:
    def test_title(self, client):
        html = _html(client, "/settings")
        assert "Settings" in _title_text(html)

    def test_sidebar_sections_present(self, client):
        html = _html(client, "/settings")
        assert 'id="databricks-section"' in html
        assert 'id="global-section"' in html

    def test_host_display(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="currentHostDisplay") is not None

    def test_token_status(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="tokenStatus") is not None

    def test_warehouse_select(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="settingsWarehouseSelect") is not None
        assert "Build SQL Warehouse" in html
        assert _find(_tags(html), id_="buildUseSea") is None
        assert _find(_tags(html), id_="useCloudFetch") is not None
        assert "Query SQL Warehouse" in html
        lakehouse_build = _find(
            _tags(html), tag="select", id_="deltaBuildWarehouseSelect"
        )
        assert lakehouse_build is not None
        assert "disabled" not in lakehouse_build

    def test_test_connection_button(self, client):
        html = _html(client, "/settings")
        btn = _find(_tags(html), id_="btnTestConnection")
        assert btn is not None
        assert "Test Connection" in html

    def test_save_all_button(self, client):
        html = _html(client, "/settings")
        assert 'btn-save-settings' in html

    def test_graph_db_lakebase_health_block_present(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="lakebaseGraphHealthDl") is not None

    def test_graph_db_lakebase_sync_controls_present(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="lakebaseSyncMode") is not None
        assert _find(_tags(html), id_="lakebaseManagedSyncPanel") is not None

    def test_registry_tabs_on_home(self, client):
        html = _html(client, "/")
        tags = _tags(html)
        assert _find(tags, id_="registryModal") is None
        assert _find(tags, id_="homeRegistryModal") is not None
        assert _find(tags, id_="registryDomainsSection") is not None
        assert _find(tags, id_="registryStatus") is not None
        tabs = _find(tags, id_="homeTabs")
        assert tabs is not None
        tab_classes = _class_tokens(tabs.get("class", ""))
        assert "home-nav-tiles" in tab_classes
        assert "nav-tabs" not in tab_classes
        content = _find(tags, id_="homeTabContent")
        assert content is not None
        assert "ob-tab-content" not in _class_tokens(content.get("class", ""))
        assert 'id="registryDropdown"' not in html
        assert "home-registry-dialog" in html

    def test_registry_legacy_url_redirects(self, client):
        resp = client.get("/registry/", follow_redirects=False)
        assert resp.status_code in (301, 302, 307, 308)
        assert "section=domains" in (resp.headers.get("location") or "")

    def test_teams_on_settings_admin_page(self, client):
        settings_html = _html(client, "/settings")
        home_html = _html(client, "/")
        assert _find(_tags(settings_html), id_="teamsMatrixContainer") is not None
        assert 'id="teams-section"' in settings_html
        assert 'teamsMatrixContainer' not in home_html

    def test_schedule_on_settings_page(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="schedulesTableContainer") is not None
        assert 'id="schedule-section"' in html

    def test_runs_on_settings_page(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="settingsRunsDomain") is not None
        assert 'id="runs-section"' in html

    def test_api_on_settings_page(self, client):
        html = _html(client, "/settings")
        assert _find(_tags(html), id_="apiEndpointCards") is not None
        assert 'id="api-section"' in html

    def test_body_has_page_id_settings(self, client):
        """<body data-page="settings"> must be set so the lifecycle gate's
        generic form-field disabler does not grey out Settings when a
        PUBLISHED domain is loaded (issue #78)."""
        html = _html(client, "/settings")
        assert 'data-page="settings"' in html

    def test_body_has_page_id_home(self, client):
        """Home shares Settings' L2 pattern (Back to context, no workspace rail)."""
        html = _html(client, "/")
        assert 'data-page="home"' in html

    def test_settings_subnav_has_only_return_link_markup(self, client):
        html = _html(client, "/settings")
        tags = _tags(html)
        settings_nav = _find(tags, id_="settingsDomainReturnNav")
        assert settings_nav is not None
        assert _find(tags, id_="domainWorkspaceSubnavNav") is None
        settings_link = _find(tags, tag="a", id_="settingsDomainReturnLink")
        assert settings_link is not None
        assert settings_link.get("href") == "/domain/"
        assert settings_link.get("title") == "Back to context"
        assert settings_link.get("aria-label") == "Back to context"
        settings_inner = re.search(
            r'<a\b[^>]*id="settingsDomainReturnLink"[^>]*>(.*?)</a>',
            html,
            flags=re.DOTALL,
        )
        assert settings_inner is not None
        assert "Back to context" in settings_inner.group(1)
        assert "Back to domain management" not in settings_inner.group(1)
        assert re.search(
            r'<a\b[^>]*id="settingsDomainReturnLink"[^>]*>.*\bbi-arrow-left\b.*</a>',
            html,
            flags=re.DOTALL,
        )


# =====================================================
# ONTOLOGY PAGE
# =====================================================


class TestOntologyPage:
    def test_title(self, client):
        html = _html(client, "/ontology")
        assert "Ontology" in _title_text(html)

    def test_sidebar_present(self, client):
        html = _html(client, "/ontology")
        assert _find(_tags(html), class_="sidebar-nav") is not None

    @pytest.mark.parametrize(
        "section",
        [
            "information",
            "import",
            "wizard",
            "map",
            "semantic",
            "dataquality",
            "designchecks",
            "if-then",
            "axioms",
        ],
    )
    def test_sidebar_has_section_link(self, client, section):
        html = _html(client, "/ontology")
        tags = _tags(html)
        found = any(t == "a" and a.get("data-section") == section for t, a in tags)
        assert found, f"Sidebar link for section '{section}' not found"

    @pytest.mark.parametrize(
        "section_id",
        [
            "information-section",
            "import-section",
            "wizard-section",
            "map-section",
            "semantic-section",
            "dataquality-section",
            "designchecks-section",
            "if-then-section",
            "axioms-section",
        ],
    )
    def test_section_div_exists(self, client, section_id):
        html = _html(client, "/ontology")
        assert (
            _find(_tags(html), id_=section_id) is not None
        ), f"Section div #{section_id} not found"

    def test_ontology_map_script_loaded(self, client):
        html = _html(client, "/ontology")
        assert any("ontology-map.js" in src for src in _script_srcs(html))
        assert not any("ontoviz.js" in src for src in _script_srcs(html))
        assert any("ontology-persistence.js" in src for src in _script_srcs(html))

    def test_studio_view_select_present(self, client):
        html = _html(client, "/ontology")
        assert _find(_tags(html), id_="studioViewBtn") is not None

    def test_ontology_core_script_loaded(self, client):
        html = _html(client, "/ontology")
        assert any("ontology-core.js" in src for src in _script_srcs(html))

    def test_wizard_tab(self, client):
        html = _html(client, "/ontology")
        assert _find(_tags(html), id_="wizard-tab-metadata") is not None

    def test_wizard_select_all_checkbox(self, client):
        html = _html(client, "/ontology")
        assert _find(_tags(html), id_="wizardSelectAllCheckbox") is not None


# =====================================================
# MAPPING (hosted under Graph /dtwin/)
# =====================================================


class TestMappingUnderGraph:
    """Mapping (Visual / List tabs + summary) lives on Graph → Prepare; /mapping/ redirects there."""

    def test_legacy_mapping_url_lands_on_graph(self, client):
        html = _html(client, "/mapping")
        assert "Playground" in _title_text(html)

    def test_sidebar_present(self, client):
        html = _html(client, "/dtwin/")
        assert _find(_tags(html), class_="sidebar-nav") is not None

    def test_sidebar_has_prepare_but_no_mapping_link(self, client):
        # Prepare is in the Context sidebar (routes to the Graph page), not the Graph sidebar.
        context_tags = _tags(_html(client, "/domain/"))
        hrefs = [a.get("href") or "" for t, a in context_tags if t == "a"]
        assert any(h.startswith("/dtwin/?section=sync") for h in hrefs)
        graph_tags = _tags(_html(client, "/dtwin/"))
        sections = {a.get("data-section") for t, a in graph_tags if t == "a"}
        assert "sync" not in sections
        assert "design" not in sections
        assert _find(graph_tags, id_="design-section") is None

    def test_prepare_has_visual_and_list_tabs(self, client):
        html = _html(client, "/dtwin/")
        tags = _tags(html)
        assert _find(tags, id_="buildTabVisualBtn") is not None
        assert _find(tags, id_="buildTabListBtn") is not None
        assert _find(tags, id_="manualAssignmentTree") is not None
        assert not any(t == "a" and a.get("data-section") == "manual" for t, a in tags)

    def test_sidebar_has_no_import_or_automap_or_diagnostics_page(self, client):
        html = _html(client, "/dtwin/")
        tags = _tags(html)
        assert not any(t == "a" and a.get("data-section") == "import" for t, a in tags)
        assert not any(t == "a" and a.get("data-section") == "autoassign" for t, a in tags)
        assert not any(t == "a" and a.get("data-section") == "diagnostics" for t, a in tags)
        assert _find(tags, id_="import-section") is None
        assert _find(tags, id_="autoassign-section") is None
        assert _find(tags, id_="diagnostics-section") is None
        assert _find(tags, id_="mappingImportR2RMLBtn") is not None
        assert _find(tags, id_="information-section") is None
        assert _find(tags, id_="gaugeMapEntities") is not None  # mapping summary, on the Prepare tab
        assert _find(tags, id_="autoAssignModal") is not None
        assert _find(tags, id_="openAutoAssignModalBtn") is not None
        assert _find(tags, id_="mappingDiagnosticsModal") is not None

    def test_mapping_core_script_loaded(self, client):
        html = _html(client, "/dtwin/")
        assert any("mapping-core.js" in src for src in _script_srcs(html))


# =====================================================
# DOMAIN PAGE
# =====================================================


class TestDomainPage:
    def test_title(self, client):
        html = _html(client, "/domain")
        assert "Configuration" in _title_text(html)

    def test_sidebar_present(self, client):
        html = _html(client, "/domain")
        assert _find(_tags(html), class_="sidebar-nav") is not None

    @pytest.mark.parametrize(
        "section",
        ["information", "metadata", "documents", "validation", "discussions"],
    )
    def test_sidebar_has_section_link(self, client, section):
        html = _html(client, "/domain")
        tags = _tags(html)
        found = any(t == "a" and a.get("data-section") == section for t, a in tags)
        assert found, f"Sidebar link for section '{section}' not found"

    def test_general_precedes_configuration_in_domain_menu(self, client):
        """General (Cockpit) precedes Configuration in the Domain sidebar."""
        html = _html(client, "/domain")
        general = html.index('data-section="validation"')
        configuration = html.index('data-section="information"')
        assert general < configuration

    @pytest.mark.parametrize(
        "section_id",
        ["information-section", "metadata-section", "validation-section",
         "audit-section", "mytasks-section", "discussions-section"],
    )
    def test_section_div_exists(self, client, section_id):
        html = _html(client, "/domain")
        assert _find(_tags(html), id_=section_id) is not None

    def test_audit_section_link_and_script(self, client):
        html = _html(client, "/domain")
        tags = _tags(html)
        assert any(t == "a" and a.get("data-section") == "audit" for t, a in tags)
        assert any("domain-audit.js" in src for src in _script_srcs(html))

    def test_no_dead_runs_section(self):
        """The Domain menu has no Runs item, so the section was unreachable.
        Left in, it would render analytics history on a page about the
        domain record."""
        html = Path("src/front/templates/domain.html").read_text(encoding="utf-8")
        assert 'id="runs-section"' not in html

    def test_run_details_modal_and_script_survive(self, client):
        """domain-audit.js reuses showRunDetailsObj to expand build entries
        in the audit timeline, so the script and the modal must stay even
        though the section is gone."""
        html = _html(client, "/domain")
        assert any("domain-runs.js" in src for src in _script_srcs(html))
        assert _find(_tags(html), id_="runDetailsModal") is not None

    def test_collaboration_section_assets_loaded(self, client):
        """The new Domain → Collaboration timeline ships its own JS module
        and a container the script populates."""
        html = _html(client, "/domain")
        assert any(
            "domain-collaboration.js" in src for src in _script_srcs(html)
        )
        assert _find(_tags(html), id_="domainDiscussionsContainer") is not None
        assert _find(_tags(html), id_="domainMyTasksContainer") is not None

    def test_kpi_band_removed(self, client):
        """The KPI band no longer sits at the top of the Configuration page."""
        html = _html(client, "/domain")
        assert _find(_tags(html), id_="domainKpiPanel") is None
        for kpi_id in (
            "kpiEntities", "kpiRelationships", "kpiMappings",
            "kpiStatus", "kpiVersion",
        ):
            assert _find(_tags(html), id_=kpi_id) is None


# =====================================================
# DIGITAL TWIN PAGE
# =====================================================


class TestDigitalTwinPage:
    def test_title(self, client):
        html = _html(client, "/dtwin/")
        assert "Playground" in _title_text(html)

    def test_sidebar_present(self, client):
        html = _html(client, "/dtwin/")
        assert _find(_tags(html), class_="sidebar-nav") is not None

    @pytest.mark.parametrize(
        "section", ["dataquality", "sigmagraph", "graphql", "reasoning"]
    )
    def test_sidebar_has_section_link(self, client, section):
        html = _html(client, "/dtwin/")
        tags = _tags(html)
        found = any(t == "a" and a.get("data-section") == section for t, a in tags)
        assert found, f"Sidebar link for section '{section}' not found"

    def test_sigmagraph_section_present(self, client):
        html = _html(client, "/dtwin/")
        assert _find(_tags(html), id_="sigmagraph-section") is not None

    def test_playground_sidebar_consistent_across_dtwin_and_intelligence(self, client):
        dtwin_tags = _tags(_html(client, "/dtwin/"))
        intel_tags = _tags(_html(client, "/intelligence/?section=analytics"))

        dtwin_titles = [
            a.get("data-sidebar-title")
            for t, a in dtwin_tags
            if t == "a" and a.get("data-sidebar-title")
        ]
        intel_titles = [
            a.get("data-sidebar-title")
            for t, a in intel_tags
            if t == "a" and a.get("data-sidebar-title")
        ]
        assert dtwin_titles == intel_titles
        assert dtwin_titles[0] == "Playground Home"
        assert dtwin_titles.index("Explorer") < dtwin_titles.index("Analytics")

        # On /dtwin/, Intelligence items link to /intelligence/?section=...
        dtwin_hrefs = {a.get("href") for t, a in dtwin_tags if t == "a"}
        assert "/intelligence/?section=analytics" in dtwin_hrefs
        assert "/intelligence/?section=scenarios" in dtwin_hrefs

        # On /intelligence/, Graph items link back to /dtwin/?section=... and
        # Intelligence items switch in-page via data-section.
        intel_hrefs = {a.get("href") for t, a in intel_tags if t == "a"}
        intel_sections = {a.get("data-section") for t, a in intel_tags if t == "a"}
        assert "/dtwin/?section=sigmagraph" in intel_hrefs
        assert "analytics" in intel_sections
        assert "scenarios" in intel_sections

        # Bare /intelligence/ redirects to Playground Home on /dtwin/?section=home.
        resp = client.get("/intelligence/", follow_redirects=False)
        assert resp.status_code == 303
        assert resp.headers["location"] == "/dtwin/?section=home"

    def test_build_page_hosts_runs_tab(self, client):
        """Build-run history lives under Graph → Build → Runs (not a sidebar item)."""
        html = _html(client, "/dtwin/")
        tags = _tags(html)
        assert _find(tags, id_="runs-section") is None
        assert _find(tags, id_="buildTabRunsBtn") is not None
        assert _find(tags, id_="buildPaneRuns") is not None
        assert _find(tags, id_="runsTableBody") is not None

    def test_sigma_script_loaded(self, client):
        html = _html(client, "/dtwin/")
        assert any("sigma" in src.lower() for src in _script_srcs(html))


# =====================================================
# SEMANTIC PAGE
# =====================================================


class TestSemanticPage:
    def test_hosts_home_code_lists_and_import(self, client):
        html = _html(client, "/semantic/")
        tags = _tags(html)
        for id_ in ("home-section", "entities-section", "semEntMap", "codelists-section", "codeListModal", "import-section", "skosImportFile", "skosImportRun"):
            assert _find(tags, id_=id_) is not None, id_
        assert _find(tags, id_="codeListImportModal") is None
        assert any("ontology-code-lists.js" in src for src in _script_srcs(html))
        assert any("semantic-import.js" in src for src in _script_srcs(html))
        assert any("semantic-init.js" in src for src in _script_srcs(html))

    def test_opens_without_a_context_like_settings(self, client):
        resp = client.get("/semantic/", follow_redirects=False)
        assert resp.status_code == 200
        tags = _tags(resp.text)
        assert _find(tags, id_="semEntMap") is not None
        assert _find(tags, id_="codeListNoContext") is not None
        assert _find(tags, id_="skosImportNoContext") is not None
        assert _find(tags, id_="codeListRows") is None
        assert _find(tags, id_="skosImportFile") is None

    def test_ontology_keeps_the_lookup_but_not_the_section(self, client):
        html = _html(client, "/ontology/")
        assert _find(_tags(html), id_="codelists-section") is None
        assert any("ontology-code-lists.js" in src for src in _script_srcs(html))


# =====================================================
# ABOUT PAGE
# =====================================================


class TestAboutPage:
    def test_renders(self, client):
        html = _html(client, "/about")
        assert _find(_tags(html), tag="nav", class_="navbar") is not None

    def test_has_content(self, client):
        html = _html(client, "/about")
        assert "OntoBricks" in html
