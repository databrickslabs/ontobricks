"""Studio entity panel: a virtual entity is frozen, only Unlink stays available."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
PANELS = REPO_ROOT / "src/front/static/ontology/js/ontology-shared-panels.js"
MAP_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-map.js"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _function(js: str, signature: str) -> str:
    start = js.index(signature)
    end = js.find("\n}\n", start)
    return js[start:end]


def test_edit_panel_falls_back_to_the_frozen_view_for_a_virtual_entity():
    body = _function(_read(PANELS), "async function openEntityPanelForEdit(")
    assert "if (cls.reference) return openEntityPanelForView(idx, options);" in body
    # The view-only panel never reaches the editable setup.
    assert body.index("if (cls.reference)") < body.index("sharedPanelViewOnly = false;")


def test_view_panel_records_the_entity_name_for_unlink():
    body = _function(_read(PANELS), "async function openEntityPanelForView(")
    assert "sharedPanelOriginalName = cls.name;" in body


def test_form_explains_why_it_is_frozen():
    js = _read(PANELS)
    assert "Virtual entity: it belongs to" in js
    assert "cannot be edited here" in js


def test_unlink_stays_available_to_editors_of_a_frozen_panel():
    js = _read(PANELS)
    row = _function(js, "function _referenceBridgeRow(ref)")
    assert "_canEditOntologyPanel() ?" in row
    assert "_referenceBridgeRow(sharedPanelReference)" in js


def test_unlink_reopens_the_panel_as_editable():
    body = _function(_read(PANELS), "async function unlinkSharedEntityReference()")
    assert "editClassByName(name);" in body


def test_auto_icons_leave_virtual_entities_alone():
    body = _function(_read(MAP_JS), "async function autoAssignEntityIcons()")
    assert "filter(cls => !cls.reference)" in body


def test_unlink_notice_points_to_the_model_tab_bridges_section():
    js = _read(PANELS)
    assert "Unlink it (Model tab, Bridges section)" in js
    assert "Links tab" not in js


def test_derived_bridge_row_yields_to_a_manual_bridge_to_the_same_target():
    js = _read(PANELS)
    body = _function(js, "function renderSharedEntityBridges(")
    assert "_manualBridgeCoversReference(sharedPanelReference)" in body
    helper = _function(js, "function _manualBridgeCoversReference(")
    assert "target === (ref.domain || '')" in helper
    assert "b.target_class_uri === classUri" in helper


def test_virtual_origin_label_is_clickable_to_open_source_context():
    js = _read(PANELS)
    assert "${_virtualOriginHtml(cls)}" in js
    helper = _function(js, "function _virtualOriginHtml(")
    assert "openVirtualEntitySource(this.dataset.domain, this.dataset.version)" in helper
    opener = _function(js, "async function openVirtualEntitySource(")
    assert "fetch('/domain/load-from-uc'" in opener
    assert "window.location.href = '/ontology/'" in opener


def test_canvas_overview_panel_lists_virtual_dependencies_and_incoming_usages():
    js = _read(PANELS)
    overview = _function(js, "function _renderOntologyOverviewBody(")
    assert "Dependencies (Virtual entities)" in overview
    assert "Used by other contexts" in overview
    assert "_contextLinkHtml(origin.domain, origin.version)" in overview
    assert "_contextLinkHtml(u.consumerDomain, u.consumerVersion)" in overview
    fetcher = _function(js, "function _fetchOntologyIncomingUsages(")
    assert "/settings/registry/bridges" in fetcher
    assert "/domain/version-status" in fetcher


def test_entity_deletion_is_blocked_when_used_in_another_context():
    panels_js = _read(PANELS)
    guard = _function(panels_js, "async function guardEntityDeletionForCrossContextUsages(")
    assert "Cannot Delete Entity" in guard
    assert "hideCancel: true" in guard
    assert "return false;" in guard

    map_js = _read(MAP_JS)
    assert "guardEntityDeletionForCrossContextUsages([entityName])" in _function(
        map_js, "async function deleteEntityFromMap("
    )
    assert "guardEntityDeletionForCrossContextUsages(names)" in _function(
        map_js, "async function deleteEntitiesFromMap("
    )

    entities_js = _read(REPO_ROOT / "src/front/static/ontology/js/ontology-entities.js")
    assert "guardEntityDeletionForCrossContextUsages([className])" in _function(
        entities_js, "async function removeClass("
    )


def test_virtual_entity_panel_allows_changing_target_version():
    panels_js = _read(PANELS)
    assert 'id="virtualEntityVersionSelect"' in panels_js
    assert 'onchange="repinVirtualEntityVersion(this)"' in panels_js
    loader = _function(panels_js, "async function _populateVirtualVersionSelect(")
    assert "/ontology/entity-import/domains/" in loader
    repinner = _function(panels_js, "async function repinVirtualEntityVersion(")
    assert "fetch('/ontology/entity-import/repin'" in repinner
    assert "openEntityPanelForView(idx)" in repinner




