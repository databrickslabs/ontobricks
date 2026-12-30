"""
E2E — Graph → Management → Prepare (Mapping merged into Prepare).

The Prepare page tabs are Informations | Visual | List | Runs | Overrides. Visual and
List share one mapping toolbar + bottom panel (hidden on the other tabs); the former
Mapping → Informations content is appended to the Prepare tab. Legacy ``/mapping/``,
``?section=design|information|manual`` URLs redirect into ``section=sync&tab=…``.

``needs_domain`` makes local runs seed a session domain — otherwise every
workspace URL 303s to Home.
"""

import pytest

pytestmark = pytest.mark.needs_domain

ONTOLOGY_JS = """
() => {
    MappingState.loadedOntology = {
        classes: [
            {uri: 'http://e2e.test/Customer', name: 'Customer', label: 'Customer', dataProperties: []},
            {uri: 'http://e2e.test/Order', name: 'Order', label: 'Order', dataProperties: []},
        ],
        properties: [
            {uri: 'http://e2e.test/places', name: 'places', label: 'places',
             type: 'ObjectProperty', domain: 'Customer', range: 'Order'},
        ],
    };
    MappingState.config = {entities: [], relationships: []};
    MappingState.initialized = true;
}
"""


def _open_mapping(page, live_server, query="section=sync"):
    page.goto(f"{live_server}/dtwin/?{query}")
    page.wait_for_load_state("domcontentloaded")
    page.wait_for_function("() => typeof MappingStudioTabs !== 'undefined'")
    page.wait_for_timeout(400)


def _tab_param(page):
    return page.evaluate("new URL(location.href).searchParams.get('tab')")


def _section_param(page):
    return page.evaluate("new URL(location.href).searchParams.get('section')")


def _load_fake_ontology(page):
    page.wait_for_function(
        "() => typeof MappingState !== 'undefined' && MappingState.initialized",
        timeout=15000,
    )
    page.evaluate(ONTOLOGY_JS)


class TestMappingNavigation:
    def test_sidebar_has_prepare_and_no_mapping_entry(self, page, live_server):
        _open_mapping(page, live_server)
        order = page.evaluate(
            """() => Array.from(document.querySelectorAll('a[data-section]'))
                     .map(a => a.dataset.section)"""
        )
        for gone in ("design", "information", "manual"):
            assert gone not in order
        idx = order.index("sync")
        assert order[idx : idx + 2] == ["sync", "insight"]

    def test_prepare_tabs_order_and_default(self, page, live_server):
        _open_mapping(page, live_server)
        assert page.locator("#sync-section").is_visible()
        tabs = page.evaluate(
            """() => Array.from(document.querySelectorAll('#buildPageTabs [data-build-tab]'))
                     .map(b => b.dataset.buildTab)"""
        )
        assert tabs == ["build", "visual", "list", "runs", "inferred", "r2rml"]
        assert "active" in page.locator("#buildTabBuildBtn").get_attribute("class")
        assert page.evaluate("MappingStudioTabs.current()") == "build"

    @pytest.mark.parametrize(
        "url, expected_tab",
        [
            ("/mapping/", "build"),
            ("/dtwin/?section=design", "build"),
            ("/dtwin/?section=sync&tab=visual", "visual"),
            ("/dtwin/?section=information", "build"),
            ("/dtwin/?section=manual", "list"),
        ],
    )
    def test_legacy_urls_land_on_prepare_tab(
        self, page, live_server, url, expected_tab
    ):
        page.goto(f"{live_server}{url}")
        page.wait_for_load_state("domcontentloaded")
        page.wait_for_function("() => typeof MappingStudioTabs !== 'undefined'")
        page.wait_for_timeout(500)
        assert "/dtwin" in page.url
        assert _section_param(page) == "sync"
        assert _tab_param(page) == expected_tab
        assert page.evaluate("MappingStudioTabs.current()") == expected_tab


class TestMappingTabs:
    def test_tab_clicks_sync_url_and_bottom_panel(self, page, live_server):
        _open_mapping(page, live_server, "section=sync&tab=build")
        panel = page.locator("#mappingRightPanel")
        toolbar = page.locator("#mappingStudioActions")
        assert "d-none" in (panel.get_attribute("class") or "")
        assert "d-none" in (toolbar.get_attribute("class") or "")

        page.locator("#buildTabVisualBtn").click()
        page.wait_for_timeout(300)
        assert _tab_param(page) == "visual"
        assert "d-none" not in (panel.get_attribute("class") or "")
        assert "d-none" not in (toolbar.get_attribute("class") or "")

        page.locator("#buildTabListBtn").click()
        page.wait_for_timeout(300)
        assert _tab_param(page) == "list"
        assert page.locator("#buildPaneList").is_visible()
        assert page.locator("#manualAssignmentTree").count() == 1
        assert "d-none" not in (panel.get_attribute("class") or "")

        page.locator("#buildTabRunsBtn").click()
        page.wait_for_timeout(300)
        assert _tab_param(page) == "runs"
        assert "d-none" in (panel.get_attribute("class") or "")

        page.locator("#buildTabBuildBtn").click()
        page.wait_for_timeout(300)
        assert _tab_param(page) == "build"
        assert "d-none" in (panel.get_attribute("class") or "")

    def test_prepare_tab_appends_the_mapping_summary(self, page, live_server):
        _open_mapping(page, live_server, "section=sync&tab=build")
        assert page.locator("#buildPaneBuild #gaugeMapEntities").count() == 1
        assert page.locator("#buildPaneBuild #mappingStatusBadge").count() == 1
        assert page.locator("#metadataPrerequisite, #ontologyPrerequisite").count() == 0
        # Data Assets / Ontology are small lines under Mapping in the Readiness Status.
        lines = page.locator("[data-mapping-prereq]:visible")
        lines.first.wait_for(state="visible", timeout=10_000)
        assert "Data Assets" in lines.first.inner_text()
        assert "Ontology" in lines.first.inner_text()

    def test_visual_and_list_tabs_host_r2rml_import_export(self, page, live_server):
        _open_mapping(page, live_server, "section=sync&tab=visual")
        assert page.locator("#mappingImportR2RMLBtn").is_visible()
        assert page.locator("#mappingExportR2RMLBtn").is_visible()

    def test_opens_automap_modal(self, page, live_server):
        _open_mapping(page, live_server, "section=sync&tab=visual")
        btn = page.locator("#openAutoAssignModalBtn")
        assert btn.count() == 1
        if btn.get_attribute("aria-disabled") == "true":
            pytest.skip("Auto-Map is gated on an LLM serving endpoint (none configured)")
        btn.click()
        page.wait_for_timeout(300)
        assert page.locator("#autoAssignModal").is_visible()
        assert page.locator("#startAutoAssignBtn").is_visible()

    def test_build_page_has_diagnostics_modal(self, page, live_server):
        _open_mapping(page, live_server, "section=sync")
        assert page.locator("#mappingDiagnosticsModal").count() == 1


class TestVisualListSelectionSync:
    """Selecting an item in Visual highlights it in List, and vice versa."""

    def _render(self, page, live_server):
        page.route(
            "**/ontology/load*",
            lambda route: route.fulfill(
                status=200,
                content_type="application/json",
                body='{"success": true, "ontology": {"classes": ['
                '{"uri": "http://e2e.test/Customer", "name": "Customer", "label": "Customer", "dataProperties": []},'
                '{"uri": "http://e2e.test/Order", "name": "Order", "label": "Order", "dataProperties": []}],'
                '"properties": [{"uri": "http://e2e.test/places", "name": "places", "label": "places",'
                '"type": "ObjectProperty", "domain": "Customer", "range": "Order"}]}}',
            ),
        )
        _open_mapping(page, live_server, "section=sync&tab=visual")
        page.wait_for_load_state("networkidle")
        _load_fake_ontology(page)
        page.evaluate("refreshMappingDesign()")
        page.wait_for_function(
            "() => document.querySelectorAll('.mapping-map-node').length === 2"
            " && d3.selectAll('.mapping-map-node').filter(d => d.name === 'Order').size() === 1",
            timeout=15000,
        )
        page.evaluate("ManualModule.initialized = true; ManualModule.buildTree()")

    def _map_selected(self, page):
        return page.evaluate(
            """() => d3.selectAll('.mapping-map-node.selected').data()
                     .map(d => d.uri || d.name)"""
        )

    def _list_selected(self, page):
        return page.evaluate(
            """() => Array.from(document.querySelectorAll(
                    '#manualAssignmentTree .manual-tree-node-content.selected'))
                 .map(el => el.closest('.manual-tree-node').dataset.uri)"""
        )

    def test_visual_diagram_is_centered_on_render(self, page, live_server):
        self._render(page, live_server)
        page.wait_for_timeout(600)
        transform = page.evaluate(
            "() => { const t = d3.zoomTransform(mappingMapSvg.node());"
            " return {x: t.x, y: t.y, k: t.k}; }"
        )
        assert transform["k"] <= 1.0
        assert (transform["x"], transform["y"]) != (0, 0)

    def test_visual_click_selects_row_in_list(self, page, live_server):
        self._render(page, live_server)
        # The map re-renders asynchronously after the tree is built, so the
        # Order node can be detached between a "wait" and a later "click".
        # Find the node and dispatch the click in the same in-page task: the
        # predicate returns true only after the click, so it fires exactly once.
        page.wait_for_function(
            """() => {
                const node = d3.selectAll('.mapping-map-node')
                    .filter(d => d.name === 'Order').node();
                if (!node) return false;
                node.dispatchEvent(new MouseEvent('click', {bubbles: true}));
                return true;
            }""",
            timeout=15000,
        )
        page.wait_for_timeout(300)
        assert self._map_selected(page) == ["http://e2e.test/Order"]
        assert self._list_selected(page) == ["http://e2e.test/Order"]

        page.locator("#buildTabListBtn").click()
        page.wait_for_timeout(500)
        assert self._list_selected(page) == ["http://e2e.test/Order"]

    def test_list_click_selects_node_in_visual(self, page, live_server):
        self._render(page, live_server)
        page.locator("#buildTabListBtn").click()
        page.wait_for_timeout(500)
        page.evaluate("ManualModule.buildTree()")
        page.locator(
            '#manualAssignmentTree .manual-tree-node.item-node[data-type="entity"]'
            '[data-uri="http://e2e.test/Customer"] > .manual-tree-node-content'
        ).click()
        page.wait_for_timeout(300)
        assert self._list_selected(page) == ["http://e2e.test/Customer"]
        assert self._map_selected(page) == ["http://e2e.test/Customer"]

    def test_select_in_tree_expands_collapsed_parent(self, page, live_server):
        self._render(page, live_server)
        page.locator("#buildTabListBtn").click()
        page.wait_for_timeout(500)
        page.evaluate(
            """() => {
                ManualModule.buildTree();
                ManualModule.collapseAll();
                ManualModule.selectInTree('entity', 'http://e2e.test/Order', 'Order');
            }"""
        )
        row = page.locator(
            '#manualAssignmentTree .manual-tree-node.item-node[data-uri="http://e2e.test/Order"]'
            " > .manual-tree-node-content"
        )
        assert "selected" in (row.get_attribute("class") or "")
        assert row.is_visible()
