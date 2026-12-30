"""Contract: Mapping Designer uses Ontology-style split cards in column mode."""

from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
PARTIALS = REPO_ROOT / "src/front/templates/partials"
# The Visual / List editor is hosted by the Prepare tab bar (Mapping merged into Prepare).
MAPPING_BUILD_TEMPLATE = PARTIALS / "dtwin/_query_build.html"
MAPPING_VISUAL_TEMPLATE = PARTIALS / "mapping/_mapping_visual.html"
MAPPING_RIGHT_PANEL_TEMPLATE = PARTIALS / "mapping/_mapping_right_panel.html"
MAPPING_PAGE_TEMPLATE = REPO_ROOT / "src/front/templates/dtwin.html"
SHARED_PANELS_CSS = REPO_ROOT / "src/front/static/ontology/css/ontology-shared-panels.css"
MAPPING_CSS = REPO_ROOT / "src/front/static/global/css/mapping.css"
MAPPING_DESIGN_CSS = REPO_ROOT / "src/front/static/mapping/css/mapping-design.css"
MAPPING_DESIGN_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-design.js"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _block(css: str, selector: str) -> str:
    stripped = re.sub(r"/\*.*?\*/", "", css, flags=re.DOTALL)
    for selectors, declarations in re.findall(
        r"([^{}]+)\{([^{}]*)\}", stripped, flags=re.DOTALL
    ):
        if any(part.strip() == selector for part in selectors.split(",")):
            return declarations
    raise AssertionError(f"Missing rule for {selector}")


def _declaration(block: str, prop: str) -> str | None:
    match = re.search(rf"(?<![a-z-]){re.escape(prop)}\s*:\s*([^;]+);", block)
    return match.group(1).strip() if match else None


def test_mapping_designer_template_uses_column_split_shell():
    html = _read(MAPPING_BUILD_TEMPLATE) + _read(MAPPING_RIGHT_PANEL_TEMPLATE)

    assert re.search(
        r'<div[^>]*id="mappingDesignerContainer"[^>]*class="[^"]*\bob-split-shell\b[^"]*\bob-split-shell--column\b|'
        r'<div[^>]*class="[^"]*\bob-split-shell\b[^"]*\bob-split-shell--column\b[^"]*"[^>]*id="mappingDesignerContainer"',
        html,
    )
    # Top content pane is the Visual|List host — not the nested canvas wrapper.
    assert re.search(
        r'<div[^>]*id="mappingStudioMainPane"[^>]*class="[^"]*\bob-split-pane\b|'
        r'<div[^>]*class="[^"]*\bob-split-pane\b[^"]*"[^>]*id="mappingStudioMainPane"',
        html,
    )
    assert re.search(
        r'class="detail-panel-resize-handle[^"]*"[^>]*>\s*<div class="resize-handle-bar"></div>\s*</div>',
        html,
        flags=re.DOTALL,
    )
    assert re.search(
        r'<div[^>]*id="mappingRightPanel"[^>]*class="[^"]*\bmapping-right-panel\b[^"]*\bob-split-pane\b|'
        r'<div[^>]*class="[^"]*\bmapping-right-panel\b[^"]*\bob-split-pane\b[^"]*"[^>]*id="mappingRightPanel"',
        html,
    )


def test_studio_main_pane_flex_fills_above_bottom_panel():
    """Visual and List share one bottom pane pinned to the shell bottom."""
    css = _read(MAPPING_DESIGN_CSS)
    main = _block(css, "#mappingStudioMainPane")
    assert _declaration(main, "flex") in {"1", "1 1 0", "1 1 0%", "1 1 auto"} or (
        _declaration(main, "flex-grow") == "1"
    )
    assert _declaration(main, "min-height") == "0"
    assert _declaration(main, "display") == "flex"
    assert _declaration(main, "flex-direction") == "column"

    active = _block(css, "#buildPageTabContent > .tab-pane.active")
    assert _declaration(active, "display") == "flex !important" or (
        _declaration(active, "display") == "flex"
    )
    assert _declaration(active, "flex-direction") == "column"
    assert _declaration(active, "flex") in {"1", "1 1 0", "1 1 0%", "1 1 auto"} or (
        _declaration(active, "flex-grow") == "1"
    )


def test_mapping_designer_canvas_wrapper_drops_shadow_sm():
    html = _read(MAPPING_VISUAL_TEMPLATE)
    map_card_open = re.search(r'<div[^>]*id="mappingMapCard"[^>]*>', html)
    assert map_card_open, "mappingMapCard wrapper is missing"
    assert "shadow-sm" not in map_card_open.group(0)


def test_mapping_designer_template_ships_placeholder():
    html = _read(MAPPING_RIGHT_PANEL_TEMPLATE)
    assert re.search(
        r'id="panelBody"[\s\S]*class="panel-placeholder"',
        html,
    )


def test_mapping_designer_ships_active_dot_grid_toggle():
    html = _read(MAPPING_VISUAL_TEMPLATE)

    toggle = re.search(r'<button[^>]*id="mappingMapToggleGrid"[^>]*>', html)
    assert toggle, "Mapping Designer grid toggle is missing"
    assert "active" in toggle.group(0)
    assert 'aria-pressed="true"' in toggle.group(0)
    assert 'title="Hide dot grid"' in toggle.group(0)
    assert 'bi-grid-3x3-gap' in html
    assert re.search(
        r'id="mapping-map-container"[^>]*class="[^"]*\bmapping-grid-visible\b|'
        r'class="[^"]*\bmapping-grid-visible\b[^"]*"[^>]*id="mapping-map-container"',
        html,
    )


def test_mapping_designer_dot_grid_matches_ontology_grid():
    css = _read(MAPPING_DESIGN_CSS)
    grid = _block(css, "#mapping-map-container.mapping-grid-visible")

    assert "radial-gradient" in grid
    assert "var(--db-text)" in grid
    assert _declaration(grid, "background-size") == "24px 24px"


def test_mapping_designer_grid_toggle_is_persisted_and_initialised():
    js = _read(MAPPING_DESIGN_JS)

    assert "mappingMapGridVisible" in js
    assert "function isMappingMapGridVisible()" in js
    assert "function applyMappingMapGridVisibility()" in js
    assert "function initMappingMapGridToggle()" in js
    assert "initMappingMapGridToggle();" in js
    assert "mappingMapToggleGrid" in js
    assert "mapping-grid-visible" in js
    assert "aria-pressed" in js


def test_mapping_page_links_shared_split_panel_css():
    html = _read(MAPPING_PAGE_TEMPLATE)
    assert (
        "static', filename='ontology/css/ontology-shared-panels.css'"
        in html
    )


def test_shared_css_defines_column_split_orientation_and_handle():
    css = _read(SHARED_PANELS_CSS)
    shell = _block(css, ".ob-split-shell--column")
    assert _declaration(shell, "display") == "flex"
    assert _declaration(shell, "flex-direction") == "column"
    assert _declaration(shell, "gap") == "0.5rem"

    handle = _block(css, ".ob-split-shell--column > .detail-panel-resize-handle")
    assert _declaration(handle, "width") == "100%"
    assert _declaration(handle, "height") == "1px"
    assert _declaration(handle, "margin-top") == "-0.25rem"
    assert _declaration(handle, "margin-bottom") == "-0.25rem"
    assert _declaration(handle, "cursor") == "row-resize"
    assert _declaration(handle, "order") == "0"

    bar = _block(css, ".ob-split-shell--column > .detail-panel-resize-handle .resize-handle-bar")
    assert _declaration(bar, "width") == "40px"
    assert _declaration(bar, "height") == "0.5px"


def test_mapping_designer_panel_css_uses_fixed_open_height_not_zero():
    css = _read(MAPPING_CSS)

    panel = _block(css, ".mapping-designer-container .mapping-right-panel")
    assert _declaration(panel, "height") == "320px"
    assert _declaration(panel, "min-height") == "200px"
    assert _declaration(panel, "max-height") == "50%"
    assert _declaration(panel, "width") == "100%"

    assert "height: 0;" not in panel
    assert ".mapping-designer-container.panel-open .mapping-right-panel" not in css
    assert ".mapping-designer-container.panel-open #mappingMapCard" not in css


def test_manual_mapping_bottom_panel_rules_remain_present():
    css = _read(MAPPING_CSS)
    assert ".manual-bottom-panel" in css


def test_open_mapping_panel_does_not_toggle_panel_open_class():
    js = _read(MAPPING_DESIGN_JS)
    match = re.search(r"function openMappingPanel\([^)]*\)\s*\{([\s\S]*?)\n\}", js)
    assert match, "openMappingPanel() must exist"
    assert "classList.add('panel-open')" not in match.group(1)


def test_close_mapping_panel_does_not_hide_panel_and_restores_placeholder():
    js = _read(MAPPING_DESIGN_JS)
    match = re.search(r"function closeMappingPanel\([^)]*\)\s*\{([\s\S]*?)\n\}", js)
    assert match, "closeMappingPanel() must exist"
    body = match.group(1)
    assert "classList.remove('panel-open')" not in body
    assert "renderMappingPanelPlaceholder()" in body
    assert "panel-placeholder" in js
    assert "releaseMappingPanel()" in body
    assert re.search(
        r"panelTitle\.innerHTML\s*=\s*'<span id=\"panelItemName\">Select Item</span>'",
        body,
    )
    assert "<i " not in body


def test_mapping_panel_resize_persistence_key_and_row_resize_cursor_exist():
    js = _read(MAPPING_DESIGN_JS)
    assert "mappingDesignerPanelHeight" in js
    assert "row-resize" in js


def test_mapping_panel_resizes_only_while_primary_button_is_held():
    js = _read(MAPPING_DESIGN_JS)
    setup = re.search(
        r"function setupMappingDesignerResizeHandle\(\)\s*\{([\s\S]*?)\n\}",
        js,
    )
    assert setup, "setupMappingDesignerResizeHandle() must exist"
    body = setup.group(1)

    assert "event.button !== 0" in body
    assert "event.buttons & 1" in body
    assert "onMouseUp()" in body


def test_canvas_background_click_still_uses_guarded_close_path():
    js = _read(MAPPING_DESIGN_JS)
    assert re.search(
        r"svg\.on\('click',\s*function\(\)\s*\{[\s\S]*guardedCloseMappingPanel\(\)",
        js,
    )


def test_canvas_background_click_skips_save_when_panel_is_unchanged():
    js = _read(MAPPING_DESIGN_JS)
    guarded_close = re.search(
        r"function guardedCloseMappingPanel\(\)\s*\{([\s\S]*?)\n\}",
        js,
    )
    assert guarded_close, "guardedCloseMappingPanel() must exist"
    body = guarded_close.group(1)

    assert "if (!currentPanelDirty)" in body
    assert body.index("if (!currentPanelDirty)") < body.index("savePanelMapping()")
    assert re.search(
        r"if \(!currentPanelDirty\)\s*\{\s*closeMappingPanel\(\);\s*return;",
        body,
    )


def test_mapping_panel_tracks_user_edits_separately_from_preview_loading():
    js = _read(MAPPING_DESIGN_JS)

    assert "let currentPanelDirty = false;" in js
    assert "function markMappingPanelDirty()" in js
    assert re.search(
        r"epSqlQuery'\)\?\.addEventListener\('input',\s*markMappingPanelDirty\)",
        js,
    )
    assert re.search(
        r"rpSqlQuery'\)\?\.addEventListener\('input',\s*markMappingPanelDirty\)",
        js,
    )


def test_resize_handle_setup_function_exists_and_is_called():
    js = _read(MAPPING_DESIGN_JS)
    assert "function setupMappingDesignerResizeHandle()" in js
    assert "setupMappingDesignerResizeHandle();" in js


def test_entity_preview_is_reused_when_mapping_query_is_unchanged():
    js = _read(MAPPING_DESIGN_JS)

    assert "const EntityPreviewCache = new Map();" in js
    assert "function restoreCachedEntityPreview(" in js
    assert re.search(
        r"if \(existingMapping\?\.sql_query\) \{"
        r"[\s\S]*?if \(!restoreCachedEntityPreview\("
        r"[\s\S]*?runEntityPanelQuery\(\{ autoLoad: true \}\)",
        js,
    )


def test_successful_entity_preview_is_cached_by_entity_sql_and_limit():
    js = _read(MAPPING_DESIGN_JS)

    assert "function cacheEntityPreview(" in js
    assert re.search(
        r"if \(result\.success\) \{"
        r"[\s\S]*?cacheEntityPreview\("
        r"[\s\S]*?applyEntityPanelPreview\(result, options\)",
        js,
    )
    assert "EntityPanelState.columns = result.columns" in js
