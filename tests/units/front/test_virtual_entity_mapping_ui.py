"""Mapping designer: virtual entities are green, cannot be mapped, and their relationships can."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
DESIGN_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-design.js"
MANUAL_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-manual.js"
REL_MODAL_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-relationship-modal.js"
DESIGN_CSS = REPO_ROOT / "src/front/static/mapping/css/mapping-design.css"
AUTOASSIGN_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-autoassign.js"
AUTOASSIGN_MODAL = REPO_ROOT / "src/front/templates/partials/mapping/_mapping_autoassign_modal.html"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


class TestNodeStatus:
    def test_reference_class_gets_virtual_status_not_unmapped(self):
        js = _read(DESIGN_JS)
        assert "const mappingStatus = isExcluded" in js
        assert "? 'excluded'" in js
        assert "const isVirtual = !!cls.reference;" in js
        assert "(isVirtual ? 'virtual' : (isMapped ?" in js
        assert "virtual: isVirtual" in js

    def test_live_refresh_keeps_virtual_nodes_virtual(self):
        js = _read(DESIGN_JS)
        assert "if (!d || d.excluded || d.virtual) return;" in js

    def test_virtual_node_has_green_style_and_reference_badge(self):
        css = _read(DESIGN_CSS)
        assert ".mapping-map-node.virtual .mapping-map-node-hitarea {" in css
        assert ".mapping-map-node-virtual-icon {" in css
        js = _read(DESIGN_JS)
        assert "_appendVirtualBadge" in js
        assert "'\\u2197'" in js

    def test_legend_and_tooltip_describe_virtual(self):
        js = _read(DESIGN_JS)
        assert "virtual: 'Virtual" in js
        assert "mapping-map-legend-line virtual" in js
        assert "mapping-map-legend-line.virtual" in _read(DESIGN_CSS)


class TestVirtualEntityIsNotMappable:
    def test_context_menu_has_no_auto_map_unmap_or_exclude_for_virtual(self):
        js = _read(DESIGN_JS)
        assert "const isVirtual = type === 'entity' && !!itemData.virtual;" in js
        assert "${isVirtual ? '<div class=\"mapping-map-context-item disabled\">" in js
        assert "Virtual: mapped in another context" in js

    def test_clicking_virtual_entity_opens_read_only_panel(self):
        js = _read(DESIGN_JS)
        assert "if (ontologyClass.reference) {" in js
        assert "renderVirtualEntityPanel(ontologyClass);" in js
        assert "function renderVirtualEntityPanel(" in js
        assert "'/ontology/entity-import/unlink'" in js

    def test_unlink_from_mapping_designer_reloads_the_ontology(self):
        js = _read(DESIGN_JS)
        assert "MappingState.loadedOntology = null;" in js

    def test_manual_view_lists_virtual_entities_as_mapped_with_badge(self):
        js = _read(MANUAL_JS)
        assert "virtual: !!cls.reference" in js or "virtual: !!cls.reference," in js
        assert "else if (item.mapped || item.virtual)" in js
        assert "manual-status-badge virtual" in js


class TestRelationshipsToVirtualEntity:
    def test_relationship_wizard_offers_virtual_endpoints(self):
        js = _read(REL_MODAL_JS)
        assert "function virtualEndpointClasses()" in js
        assert "data-class" in js
        assert "selectEndpointByClass" in js

    def test_virtual_endpoint_is_preselected_without_a_table(self):
        js = _read(REL_MODAL_JS)
        assert "if (!sourceMapping && isVirtualClass(sourceUri))" in js
        assert "if (!targetMapping && isVirtualClass(targetUri))" in js

    def test_save_keeps_the_class_uri_for_virtual_endpoints(self):
        js = _read(REL_MODAL_JS)
        assert "source_class: sourceOption?.getAttribute('data-class') || ''" in js
        assert "target_class: targetOption?.getAttribute('data-class') || ''" in js



def test_auto_assign_maps_relationships_touching_a_virtual_entity():
    js = _read(AUTOASSIGN_JS)
    # Virtual entities are never auto-mapped as entities...
    assert js.count("!c.excluded && !c.reference") == 3
    # ...but only EXCLUDED classes drop their relationships: those to a virtual
    # entity stay in scope (mapped from the local table's foreign key).
    assert "classes.filter(c => c.excluded).map(" in js
    assert "c.excluded || c.reference" not in js
    assert "Nothing to auto-map" not in js
    assert "autoAssignManualNote" not in _read(AUTOASSIGN_MODAL)
