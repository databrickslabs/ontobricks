"""Mapping is merged into Graph → Management → Prepare.

The Prepare page tabs are Informations | Visual | List | Runs | Overrides. Visual (canvas) and
List (former Manual) are the mapping editor; the former Mapping → Informations content is
appended to the Prepare tab; there is no separate Mapping sidebar item any more.
"""

from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
MENU = REPO_ROOT / "src/front/config/menu_config.json"
PARTIALS = REPO_ROOT / "src/front/templates/partials"
BUILD = PARTIALS / "dtwin/_query_build.html"
VISUAL = PARTIALS / "mapping/_mapping_visual.html"
MANUAL = PARTIALS / "mapping/_mapping_manual.html"
TOOLBAR = PARTIALS / "mapping/_mapping_toolbar.html"
RIGHT_PANEL = PARTIALS / "mapping/_mapping_right_panel.html"
INFORMATION = PARTIALS / "mapping/_mapping_information_content.html"
DTWIN = REPO_ROOT / "src/front/templates/dtwin.html"
INIT_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-init.js"
INIT_SECTION = REPO_ROOT / "src/front/static/mapping/js/mapping-init-section.js"
SIDEBAR_JS = REPO_ROOT / "src/front/static/global/js/sidebar-nav.js"
MANUAL_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-manual.js"
DESIGN_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-design.js"
RUNS_JS = REPO_ROOT / "src/front/static/domain/js/domain-runs.js"
DESIGN_CSS = REPO_ROOT / "src/front/static/mapping/css/mapping-design.css"
MAPPING_CSS = REPO_ROOT / "src/front/static/global/css/mapping.css"

TAB_ORDER = [
    "buildTabBuildBtn",
    "buildTabVisualBtn",
    "buildTabListBtn",
    "buildTabRunsBtn",
    "buildTabInferredBtn",
    "buildTabR2rmlBtn",
]


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _management_menu() -> str:
    menu = _read(MENU)
    return menu[menu.index('"id": "domain-main"') : menu.index('"id": "domain-management"')]


# ── menu / page wiring ──────────────────────────────────────────────


def test_menu_has_no_mapping_item_and_no_manual_item():
    menu = _read(MENU)
    management = _management_menu()
    assert '"id": "sync"' in management
    assert '"id": "design"' not in menu
    assert '"label": "Mapping"' not in management
    assert '"id": "manual"' not in menu


def test_dtwin_has_no_design_or_manual_section():
    html = _read(DTWIN)
    assert 'id="design-section"' not in html
    assert 'id="manual-section"' not in html
    assert "_mapping_design.html" not in html
    assert 'id="sync-section"' in html
    assert "_query_build.html" in html


# ── Prepare tab bar ─────────────────────────────────────────────────


def test_prepare_tabs_are_prepare_visual_list_runs_overrides_in_that_order():
    html = _read(BUILD)
    positions = [html.index(f'id="{tab_id}"') for tab_id in TAB_ORDER]
    assert positions == sorted(positions)
    assert 'id="buildPageTabs"' in html
    assert "ob-tabs" in html
    for name in ("build", "visual", "list", "runs", "inferred"):
        assert f'data-build-tab="{name}"' in html
    for pane in ("buildPaneBuild", "buildPaneVisual", "buildPaneList", "buildPaneRuns", "buildPaneInferred"):
        assert f'id="{pane}"' in html


def test_visual_and_list_panes_host_the_mapping_editor():
    html = _read(BUILD)
    visual = html[html.index('id="buildPaneVisual"') : html.index('id="buildPaneList"')]
    assert "_mapping_visual.html" in visual
    listing = html[html.index('id="buildPaneList"') : html.index('id="buildPaneRuns"')]
    assert "_mapping_manual.html" in listing
    assert 'id="mapping-map-container"' in _read(VISUAL)
    assert 'id="manualAssignmentTree"' in _read(MANUAL)


def test_informations_content_is_appended_to_the_prepare_tab():
    html = _read(BUILD)
    prepare = html[html.index('id="buildPaneBuild"') : html.index('id="buildPaneVisual"')]
    assert "_query_sync.html" in prepare
    assert "_query_databricks_build.html" in prepare
    assert "_mapping_information_content.html" in prepare
    # Appended: the mapping summary comes after the graph status panels.
    assert prepare.index("_query_sync.html") < prepare.index("_mapping_information_content.html")
    assert prepare.index("_query_databricks_build.html") < prepare.index("_mapping_information_content.html")
    # ...and nowhere else.
    assert _read(BUILD).count("_mapping_information_content.html") == 1
    info = _read(INFORMATION)
    for element_id in ("gaugeMapEntities", "gaugeMapAttributes", "gaugeMapRelationships",
                       "mappingStatusBadge", "entityDetailList", "relationshipDetailList"):
        assert f'id="{element_id}"' in info


def test_tab_labels_are_informations_mapping_status_runs_overrides():
    html = _read(BUILD)
    labels = re.findall(r'data-build-tab="(\w+)"[\s\S]*?</i>([^<\n]+)\n', html)
    assert [text.strip() for _, text in labels] == ["Informations", "Mapping", "Items", "Runs", "Overrides", "R2RML"]
    # Tab ids / URL values keep their names: ?tab=visual and ?tab=list still work.
    assert [tab for tab, _ in labels] == ["build", "visual", "list", "runs", "inferred", "r2rml"]


def test_r2rml_tab_has_preview_copy_download_and_regenerate():
    build_html = _read(BUILD)
    assert 'id="buildPaneR2rml"' in build_html
    assert 'partials/mapping/_mapping_r2rml_content.html' in build_html
    r2rml_html = _read(REPO_ROOT / "src/front/templates/partials/mapping/_mapping_r2rml_content.html")
    for elem_id in ("r2rmlPreview", "copyR2rml", "downloadR2rml", "regenerateR2rml", "r2rmlStatusMessage"):
        assert f'id="{elem_id}"' in r2rml_html
    r2rml_js = _read(REPO_ROOT / "src/front/static/mapping/js/mapping-r2rml.js")
    for elem_id in ("buildTabR2rmlBtn", "copyR2rml", "downloadR2rml", "regenerateR2rml", "r2rmlPreview"):
        assert elem_id in r2rml_js


def test_lakehouse_loading_message_has_the_branded_spinner():
    html = _read(REPO_ROOT / "src/front/templates/partials/dtwin/_query_databricks_build.html")
    block = html[html.index('id="dbxBuildLoadingState"') : html.index('id="dbxBuildLoadError"')]
    assert 'class="ob-spinner-svg"' in block
    assert 'class="ob-spinner-label">Loading graph information...' in block
    assert block.index("ob-spinner-svg") < block.index("Loading graph information...")


def test_first_tab_is_informations_with_the_info_icon():
    html = _read(BUILD)
    btn = html[html.index('id="buildTabBuildBtn"') : html.index('id="buildTabVisualBtn"')]
    assert '<i class="bi bi-info-circle me-1"></i>Informations' in btn
    assert "bi-hammer" not in btn
    assert 'data-build-tab="build"' in btn  # URL contract (`?tab=build`) is unchanged


def test_prerequisites_are_small_readiness_lines_not_alert_boxes():
    info = _read(INFORMATION)
    assert "metadataPrerequisite" not in info
    assert "ontologyPrerequisite" not in info
    assert "alert-secondary" not in info
    js = _read(REPO_ROOT / "src/front/static/global/js/mapping-information.js")
    assert "metadataPrerequisite" not in js
    assert "ontologyPrerequisite" not in js
    assert "function renderMappingPrereqLines(" in js
    # Both Readiness Status flavours expose the placeholder right below the Mapping row.
    sync = _read(PARTIALS / "dtwin/_query_sync.html")
    assert sync.index("syncMappingReadyBadge") < sync.index("data-mapping-prereq") < sync.index("syncNotReadyAlert")
    dbx = _read(REPO_ROOT / "src/front/static/query/js/query-databricks-build.js")
    assert dbx.index("+ diagBtn") < dbx.index("data-mapping-prereq") < dbx.index("+ notReadyAlert")
    assert "renderMappingPrereqLines()" in dbx


def test_mapping_actions_live_in_a_toolbar_hidden_outside_visual_and_list():
    html = _read(TOOLBAR)
    for element_id in ("resetMappingsDesignBtn", "openAutoAssignModalBtn", "mappingImportR2RMLBtn",
                       "mappingExportR2RMLBtn", "mappingStudioImportR2rmlFileInput"):
        assert f'id="{element_id}"' in html
    assert 'id="mappingStudioActions"' in html
    assert re.search(r'class="[^"]*\bd-none\b[^"]*"\s+id="mappingStudioActions"', html)
    assert "_mapping_toolbar.html" in _read(BUILD)
    js = _read(DESIGN_JS)
    assert "mappingStudioActions" in js


def test_visual_and_list_share_one_bottom_pane_outside_the_tab_content():
    build = _read(BUILD)
    assert 'id="mappingDesignerContainer"' in build
    tab_content_end = build.index("_mapping_right_panel.html")
    assert build.index('id="buildPageTabContent"') < tab_content_end
    visual = build[build.index('id="buildPaneVisual"') : build.index('id="buildPaneList"')]
    assert 'id="mappingRightPanel"' not in visual
    panel = _read(RIGHT_PANEL)
    assert 'id="mappingRightPanel"' in panel
    # Hidden until Visual / List is shown (Prepare is the default tab).
    assert re.search(r'class="[^"]*\bd-none\b[^"]*"\s+id="mappingRightPanel"', panel)
    assert 'id="manualBottomPanel"' not in _read(MANUAL)
    assert 'id="manualPanelBody"' not in _read(MANUAL)


def test_manual_partial_is_list_body_not_standalone_page():
    html = _read(MANUAL)
    assert 'id="mappingStudioListRoot"' in html
    assert 'id="manualAssignmentTree"' in html
    assert "Manual Mapping" not in html
    assert 'id="openAutoAssignModalManualBtn"' not in html


# ── CSS ─────────────────────────────────────────────────────────────


def test_prepare_section_is_the_full_height_page_and_embeds_cleanly():
    css = _read(DESIGN_CSS)
    assert "#sync-section #mappingStudioMainPane" in css
    assert "border-radius: 0" in css
    assert "#sync-section .mapping-right-panel" in css
    assert "design-section" not in css
    assert "#sync-section.active" in _read(MAPPING_CSS)
    assert "design-section" not in _read(MAPPING_CSS)


def test_phone_layout_lets_the_prepare_panes_flow():
    css = _read(DESIGN_CSS)
    media = css[css.index("@media (max-width: 767.98px)") :]
    assert "#buildPageTabContent > .tab-pane.active" in media
    assert "height: auto !important" in media
    assert "#buildPaneVisual #mapping-map-container" in media


# ── JS wiring ───────────────────────────────────────────────────────


def test_tab_url_is_owned_by_the_prepare_section_not_design():
    js = _read(SIDEBAR_JS)
    owners = js[js.index("_TAB_OWNERS:") : js.index("_TAB_OWNERS:") + 420]
    sync = owners[owners.index("sync:") : owners.index("]", owners.index("sync:"))]
    for tab in ("build", "visual", "list", "runs", "inferred"):
        assert f"'{tab}'" in sync
    assert not re.search(r"\n\s+design:", owners)


def test_prepare_tab_bar_normalises_and_shows_visual_and_list():
    js = _read(RUNS_JS)
    normalize = js[js.index("function _normalizeBuildPageTab") : js.index("function _syncBuildPageTab")]
    for tab in ("visual", "list", "runs", "inferred"):
        assert f"'{tab}'" in normalize
    assert "'manual'" in normalize  # legacy Mapping → Manual deep-link
    assert "data-build-tab" in js
    # Returning to the section with the tab still active refreshes the canvas.
    assert "buildPageTabReentered" in js
    assert "_activeBuildPageTab()" in js


def test_studio_tabs_glue_reacts_to_the_prepare_tab_bar():
    js = _read(DESIGN_JS)
    assert "const MappingStudioTabs" in js
    assert "#buildPageTabs" in js
    assert "'shown.bs.tab'" in js
    assert "buildPageTabReentered" in js
    assert "'mappingStudioTabInformations'" not in js
    # Bound at script load, not at DOMContentLoaded (deep-linked tab events must not be missed).
    assert re.search(r"window\.MappingStudioTabs = MappingStudioTabs;\s*MappingStudioTabs\.init\(\);", js)
    # The URL sync of every tab is owned by domain-runs.js.
    assert "_syncUrl" not in js


def test_legacy_mapping_sections_are_remapped_to_prepare():
    js = _read(INIT_SECTION)
    assert "initialSection = 'sync'" in js
    for legacy in ("'design'", "'information'", "'import'", "'manual'"):
        assert legacy in js
    assert "tab = 'list'" in js
    assert "replaceState" in js
    assert "__OB_MAPPING_STUDIO_TAB" not in js
    init = _read(INIT_JS)
    assert "__OB_MAPPING_STUDIO_TAB" not in init
    assert "'design'" not in init


def test_list_opens_the_shared_studio_panel():
    js = _read(MANUAL_JS)
    open_panel = js[js.index("openPanel: function") : js.index("initBootstrapTabs")]
    assert "openEntityMappingFromDesign" in open_panel
    assert "openRelationshipMappingFromDesign" in open_panel
    assert "manualPanelBody" not in open_panel


def test_list_waits_for_mapping_state_before_building_its_tree():
    js = _read(DESIGN_JS)
    on_shown = js[js.index("_onShown: function") : js.index("init: function ()")]
    assert "ManualModule.init()" in on_shown
    assert "MappingState.initialized && MappingState.loadedOntology" in on_shown


def test_visual_centers_diagram_by_default():
    js = _read(DESIGN_JS)
    assert "function centerMappingDiagram(" in js
    assert "window.centerMappingDiagram = centerMappingDiagram" in js
    assert "centerMappingDiagram(false)" in js
    assert "centerMappingDiagram(true)" in js
    # Reset view centers diagram
    assert "mappingMapResetView" in js
