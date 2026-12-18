"""Contract tests for the shared entity badges and hover card (OntologyEntityInfo).

The same visual layer is used by the Studio ontology map (ontology-map.js) and
the Explorer ontology viewer (query-ontology-viewer.js):
- ↗ badge (top-left) for virtual entities (reference classes);
- behaviour badge (bottom-right) with the count of actions and IF-THEN rules;
- hover card with the virtual origin (context and version), attributes and behaviours.
"""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
STATIC = REPO_ROOT / "src/front/static"
INFO_JS = STATIC / "ontology/js/ontology-entity-info.js"
MAP_JS = STATIC / "ontology/js/ontology-map.js"
VIEWER_JS = STATIC / "query/js/query-ontology-viewer.js"
MAP_CSS = STATIC / "ontology/css/ontology-map.css"
DTWIN_HTML = REPO_ROOT / "src/front/templates/dtwin.html"
ONTOLOGY_HTML = REPO_ROOT / "src/front/templates/ontology.html"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_shared_module_exposes_public_api():
    js = _read(INFO_JS)
    assert "const OntologyEntityInfo = (() => {" in js
    assert "window.OntologyEntityInfo = OntologyEntityInfo;" in js
    for name in ("isVirtual", "behaviourCount", "renderBadges", "attachTooltip", "buildHtml", "hideTooltip"):
        assert f"{name}" in js.split("return {", 1)[1]


def test_behaviour_count_includes_actions_and_business_rules():
    js = _read(INFO_JS)
    assert "(cls.actions || []).length + (cls.business_rules || []).length" in js


def test_virtual_badge_top_left_and_behaviour_badge_bottom_right():
    js = _read(INFO_JS)
    assert "_appendBadge(group, 'reference', -16, -16" in js
    assert "_appendBadge(group, 'behaviour', 16, 16" in js


def test_hover_card_shows_virtual_origin_attributes_and_behaviours():
    js = _read(INFO_JS)
    # Virtual entities show target context first and omit the behaviours section.
    assert "virtual ? _virtualSection(cls) : ''" in js
    assert "virtual ? '' : _behavioursSection(cls)" in js
    assert "origin.domain" in js
    assert "origin.version" in js
    # Attributes render as compact wrapping chips so long lists stay readable.
    assert "_attributesSection(cls)" in js
    assert "_chips(attrs, attrs.length)" in js
    css = _read(MAP_CSS)
    assert ".ob-entity-info-chips {" in css
    assert ".ob-entity-info-chip {" in css


def test_hover_card_escapes_ontology_text():
    js = _read(INFO_JS)
    assert "escapeHtml(" in js
    # Ontology labels and names are user data: never interpolate them raw into innerHTML.
    assert "${escapeHtml(label)}" in js
    assert "${escapeHtml(cls.name)}" in js
    assert "${cls." not in js
    assert "${dp." not in js
    assert "${ref." not in js


def test_tooltip_uses_namespaced_listeners_and_does_not_block_pointer():
    js = _read(INFO_JS)
    assert "'mouseenter.entityinfo'" in js
    assert "'mouseleave.entityinfo'" in js
    css = _read(MAP_CSS)
    assert ".ob-entity-info {" in css
    assert "pointer-events: none;" in css
    assert ".ob-entity-info[hidden]" in css


def test_css_has_behaviour_badge_and_dims_with_neighbourhood():
    css = _read(MAP_CSS)
    assert ".map-node-behaviour-badge-bg {" in css
    assert ".map-node-behaviour-badge-icon {" in css
    assert ".map-node.dimmed .map-node-behaviour-badge-bg" in css
    assert ".map-node.dimmed .map-node-behaviour-badge-icon" in css


def test_scripts_load_shared_module_before_its_consumers():
    dtwin = _read(DTWIN_HTML)
    assert dtwin.index("ontology/js/ontology-entity-info.js") < dtwin.index(
        "query/js/query-ontology-viewer.js"
    )
    ontology = _read(ONTOLOGY_HTML)
    assert ontology.index("ontology/js/ontology-entity-info.js") < ontology.index(
        "ontology/js/ontology-map.js"
    )


def test_studio_map_uses_shared_badges_and_tooltip():
    js = _read(MAP_JS)
    assert "cls: cls," in js
    assert "OntologyEntityInfo.renderBadges(entityNodeElements, d => d.cls)" in js
    assert "OntologyEntityInfo.attachTooltip(entityNodeElements, d => d.cls)" in js
    # Entity nodes no longer get the native SVG title (it would duplicate the hover card).
    assert "groupNodeElements.append('title')" in js
    assert "nodeElements.append('title')" not in js
    # Refresh path keeps the shared badges in sync with the config.
    assert "node.cls = classData;" in js
    assert "OntologyEntityInfo.renderBadges(nodeSelection, d => d.cls);" in js


def test_explorer_viewer_uses_shared_badges_and_tooltip():
    js = _read(VIEWER_JS)
    assert "cls: cls," in js
    assert "OntologyEntityInfo.renderBadges(nodeEls, d => d.cls);" in js
    assert "OntologyEntityInfo.attachTooltip(nodeEls, d => d.cls);" in js
    assert "nodeEls.append('title')" not in js
    assert "hide.bs.modal" in js


def test_studio_toolbar_has_hide_tooltips_toggle_checked_by_default():
    map_html = _read(REPO_ROOT / "src/front/templates/partials/ontology/_ontology_map.html")
    assert 'id="mapToggleHideTooltips"' in map_html
    idx = map_html.index('id="mapToggleHideTooltips"')
    tag = map_html[idx - 80 : idx + 200]
    assert 'aria-pressed="true"' in tag
    assert " active" in tag.split('id="mapToggleHideTooltips"')[0]

    map_js = _read(MAP_JS)
    assert "let mapHideTooltips" in map_js and "= true;" in map_js
    assert "initMapHideTooltipsToggle();" in map_js
    assert "OntologyEntityInfo.setTooltipsHidden(mapHideTooltips)" in map_js

    info_js = _read(REPO_ROOT / "src/front/static/ontology/js/ontology-entity-info.js")
    assert "let tooltipsHidden = false;" in info_js
    assert "if (tooltipsHidden) return;" in info_js
    assert "setTooltipsHidden" in info_js
