"""Contracts for the Explorer's "Retrieve attributes" button on virtual entities."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
VE_JS = REPO_ROOT / "src/front/static/query/js/query-virtual-entity.js"
SIGMA_JS = REPO_ROOT / "src/front/static/query/js/query-sigmagraph.js"
DTWIN_HTML = REPO_ROOT / "src/front/templates/dtwin.html"


def test_script_is_loaded_by_the_explorer_page():
    assert "query/js/query-virtual-entity.js" in DTWIN_HTML.read_text(encoding="utf-8")


def test_attributes_are_read_on_demand_from_the_endpoint():
    js = VE_JS.read_text(encoding="utf-8")
    assert "/dtwin/nodes/virtual-entity-attributes?entity_uri=" in js
    assert "retrieveVirtualEntityAttributes(" in js
    assert "'Retrieve from '" in js
    # Nothing is fetched while rendering: only the button click does it.
    render = js[js.index("function renderVirtualEntityAttributes") : js.index("function _veBodyHtml")]
    assert "fetch(" not in render


def test_values_are_cached_per_entity_and_can_be_refreshed():
    js = VE_JS.read_text(encoding="utf-8")
    assert "_veCache[entityUri] = " in js
    assert "'Refresh from '" in js


def test_failures_are_shown_and_the_button_comes_back():
    js = VE_JS.read_text(encoding="utf-8")
    assert "text-danger" in js
    assert "btn.disabled = false" in js


def test_explorer_panel_uses_it_for_virtual_entities_only():
    js = SIGMA_JS.read_text(encoding="utf-8")
    assert "if (virtualSource && typeof renderVirtualEntityAttributes === 'function')" in js
    assert "renderVirtualEntityAttributes(entity.id, virtualSource)" in js


def test_virtual_entities_never_match_this_contexts_mappings():
    """A partial name match against a local mapping would hide the virtual class
    (and its source context), so the lookup is skipped for virtual nodes."""
    js = SIGMA_JS.read_text(encoding="utf-8")
    for start in ("var entityMapping = null;\n        var typeLower", "var typeLower = (entity.type || '').toLowerCase();\n        var entityMapping = null;"):
        block = js[js.index(start) : js.index("var classInfo = null;", js.index(start))]
        assert "if (!entity.virtual) {" in block
        assert "findMappingByType(entity.type)" in block
