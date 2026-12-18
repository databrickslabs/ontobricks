"""Studio Import entity — JS helpers executed with node, plus source contracts."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
JS = REPO_ROOT / "src/front/static/ontology/js/ontology-entity-import.js"

needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="node required")

CATALOG = {
    "entities": [
        {"name": "Person", "parent": "", "exists": False},
        {"name": "Customer", "parent": "Person", "exists": False},
        {"name": "Order", "parent": "", "exists": False},
        {"name": "Address", "parent": "", "exists": True},
    ],
    "relationships": [
        {"name": "places", "domain": "Customer", "range": "Order"},
        {"name": "livesAt", "domain": "Person", "range": "Address"},
    ],
}

_HARNESS = """
const fs = require('fs');
global.window = {};
global.document = { addEventListener: () => {}, getElementById: () => null };
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const EI = window.EntityImport;
const catalog = __CATALOG__;
const result = (() => { __BODY__ })();
process.stdout.write(JSON.stringify(result));
"""


def _eval(body):
    script = (
        _HARNESS.replace("__SOURCE__", json.dumps(str(JS)))
        .replace("__CATALOG__", json.dumps(CATALOG))
        .replace("__BODY__", body)
    )
    done = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


@needs_node
def test_related_entities_cover_relations_parent_and_children():
    rel = _eval("return EI.relatedEntities(catalog, 'Customer');")
    assert {"name": "Order", "relation": "places", "direction": "out"} in rel
    assert {"name": "Person", "relation": "subClassOf", "direction": "parent"} in rel
    rel_person = _eval("return EI.relatedEntities(catalog, 'Person');")
    assert {"name": "Customer", "relation": "subClassOf", "direction": "child"} in rel_person
    assert {"name": "Address", "relation": "livesAt", "direction": "out"} in rel_person


@needs_node
def test_preview_counts_follow_backend_rules():
    assert _eval("return EI.previewImport(catalog, ['Customer'], {});") == {
        "entities": 1, "relationships": 0}
    # Order is virtual (absent here): it is created as a reference, not copied.
    assert _eval("return EI.previewImport(catalog, ['Customer', 'Order'], {}, ['Order']);") == {
        "entities": 1, "relationships": 1}
    # Address already exists: a virtual Address is converted, the relationship is created.
    assert _eval("return EI.previewImport(catalog, ['Person', 'Address'], {}, ['Address']);") == {
        "entities": 1, "relationships": 1}
    assert _eval("return EI.previewImport(catalog, ['Customer', 'Order'], {});") == {
        "entities": 2, "relationships": 1}
    # Address exists in the target: the relationship points at it, Address is not imported.
    assert _eval("return EI.previewImport(catalog, ['Person', 'Address'], {});") == {
        "entities": 1, "relationships": 1}
    assert _eval("return EI.previewImport(catalog, ['Address'], {Address: 'SalesAddress'});") == {
        "entities": 1, "relationships": 0}


@needs_node
def test_is_valid_name():
    assert _eval("return ['Ok_1', '', 'a b', '1x'].map(EI.isValidName);") == [
        True, False, False, False]


@needs_node
def test_group_matches_by_context_preserves_order_and_versions():
    grouped = _eval(
        "return EI.groupMatchesByContext(["
        "{domain: 'CRM', version: '3', name: 'Customer', attributes: 4},"
        "{domain: 'CRM', version: '2', name: 'Customer', attributes: 2},"
        "{domain: 'Sales', version: '1', name: 'Customer', attributes: 3}"
        "]);"
    )
    assert grouped == [
        {
            "domain": "CRM",
            "versions": [
                {"domain": "CRM", "version": "3", "name": "Customer", "attributes": 4},
                {"domain": "CRM", "version": "2", "name": "Customer", "attributes": 2},
            ],
        },
        {
            "domain": "Sales",
            "versions": [
                {"domain": "Sales", "version": "1", "name": "Customer", "attributes": 3},
            ],
        },
    ]


ONTOLOGY_HTML = REPO_ROOT / "src/front/templates/ontology.html"
MAP_HTML = REPO_ROOT / "src/front/templates/partials/ontology/_ontology_map.html"
MODAL_HTML = REPO_ROOT / "src/front/templates/partials/ontology/_ontology_entity_import_modal.html"


def test_studio_toolbar_has_no_add_entity_button():
    html = MAP_HTML.read_text(encoding="utf-8")
    assert 'id="mapImportEntity"' not in html
    assert "Import entity" not in html
    js = JS.read_text(encoding="utf-8")
    assert "mapImportEntity" not in js
    # Add Entity stays reachable from the canvas right-click menu.
    assert "window.openAddEntityModal = openModal" in js


def test_modal_partial_and_script_are_included():
    page = ONTOLOGY_HTML.read_text(encoding="utf-8")
    assert "partials/ontology/_ontology_entity_import_modal.html" in page
    assert page.index("ontology/js/ontology-map.js") < page.index("ontology/js/ontology-entity-import.js")
    modal = MODAL_HTML.read_text(encoding="utf-8")
    for needle in ('id="entityImportModal"', 'bi-plus-lg me-2"></i>Add Entity',
                   'id="entityCreateName"', 'id="entityCreateMatches"', 'id="entityCreateConfirm"',
                   'data-add-tab="create"', 'data-add-tab="reuse"',
                   'id="entityImportDomain"', 'id="entityImportVersion"',
                   'id="entityImportList"',
                   'id="entityImportRelated"', 'id="entityImportSummary"', 'id="entityImportConfirm"',
                   'data-bs-dismiss="modal"', "modal-lg"):
        assert needle in modal
    assert 'style="' not in modal


def test_canvas_menu_adds_entity_through_the_same_modal():
    canvas = (REPO_ROOT / "src/front/static/ontology/js/ontology-map.js").read_text(encoding="utf-8")
    assert 'data-action="add-entity"' in canvas
    assert "<span>Add Entity</span>" in canvas
    assert "Create Entity" not in canvas
    assert "openAddEntityModal({ onSave: () => { initOntologyMap(); } })" in canvas
    js = JS.read_text(encoding="utf-8")
    assert "window.openAddEntityModal = openModal;" in js


def test_create_tab_checks_names_here_and_in_other_contexts():
    js = JS.read_text(encoding="utf-8")
    assert "/ontology/entity-import/matches?name=${encodeURIComponent(name)}" in js
    assert "localClassNames().has(name.toLowerCase())" in js
    assert "OntologyState.config.classes.push(classData);" in js
    assert "await window.saveConfigToSession();" in js
    assert "Create new here anyway" in js
    assert "data-match-action=\"copy\"" in js and "data-match-action=\"link\"" in js
    assert "data-entity-name=\"${entityName}\"" in js
    assert "btn.dataset.entityName" in js
    assert "entities: action === 'copy' ? [name] : []," in js
    assert "links: action === 'link' ? [name] : []," in js


def test_entity_form_accepts_a_prefilled_name():
    panels = (REPO_ROOT / "src/front/static/ontology/js/ontology-shared-panels.js").read_text(encoding="utf-8")
    assert "if (options.name) {" in panels
    assert "panel.querySelector('#sharedEntityName')" in panels


def test_wiring_uses_routes_and_refreshes_studio():
    js = JS.read_text(encoding="utf-8")
    assert "/ontology/bridges/domains" in js
    assert "/ontology/entity-import/domains/" in js
    assert "'/ontology/entity-import'" in js
    assert "bootstrap.Modal.getOrCreateInstance" in js
    assert "loadOntologyFromSession" in js and "initOntologyMap" in js


def test_version_is_requested_before_the_catalog_and_sent_with_the_import():
    js = JS.read_text(encoding="utf-8")
    assert "/ontology/entity-import/domains/${encodeURIComponent(domain)}/versions" in js
    assert "?version=${encodeURIComponent(version)}" in js
    assert "version: state.version," in js
    assert "select.value = versions[0];" in js
    assert "loadCatalog(setVersionOptions(body.versions));" in js
    assert "entityImportVersion').addEventListener('change', e => loadCatalog(e.target.value))" in js
    assert "entityImportDomain').addEventListener('change', e => loadVersions(e.target.value))" in js


def test_every_selected_entity_chooses_copy_or_virtual():
    js = JS.read_text(encoding="utf-8")
    assert "function choiceControls(e)" in js
    assert "const copyLabel = e.exists ? 'Keep existing' : 'Copy';" in js
    assert "modeButton(e.name, 'virtual', 'Link', mode)" in js
    assert "Link with <strong>${source}</strong>. ${what}" in js
    assert "if (e.exists) buttons.push(modeButton(e.name, 'rename', 'Rename', mode));" in js
    assert "return state.mode[name] || 'copy';" in js
    assert "${e.exists && checked ? conflictControls(e) : ''}" not in js
    assert "${checked ? choiceControls(e) : ''}" in js


def test_virtual_mode_is_sent_apart_from_copies():
    js = JS.read_text(encoding="utf-8")
    assert "links: virtual" in js
    assert "filter(n => !virtual.includes(n))" in js


def test_virtual_entities_do_not_count_as_copies_in_summary():
    js = JS.read_text(encoding="utf-8")
    assert "const preview = previewImport(state.catalog, [...state.selected], renames, virtual);" in js
    assert "const nothing = preview.entities === 0 && virtual.length === 0;" in js
    assert "const virtual = virtualNames();" in js


def test_panel_derived_bridge_is_read_only_with_unlink():
    panels = (REPO_ROOT / "src/front/static/ontology/js/ontology-shared-panels.js").read_text(encoding="utf-8")
    assert "function _referenceBridgeRow(ref)" in panels
    assert "text-bg-secondary ms-1\">auto</span>" in panels
    assert "'/ontology/entity-import/unlink'" in panels
    assert "sharedPanelReference = cls.reference ? (cls.importedFrom || {}) : null;" in panels


def test_map_shows_reference_badge_top_left():
    js = (REPO_ROOT / "src/front/static/ontology/js/ontology-map.js").read_text(encoding="utf-8")
    shared = (REPO_ROOT / "src/front/static/ontology/js/ontology-entity-info.js").read_text(encoding="utf-8")
    assert "OntologyEntityInfo.renderBadges(entityNodeElements, d => d.cls)" in js
    assert "_appendBadge(group, 'reference', -16, -16" in shared
    css = (REPO_ROOT / "src/front/static/ontology/css/ontology-map.css").read_text(encoding="utf-8")
    assert ".map-node-reference-badge-bg {" in css


def test_auto_assign_never_targets_reference_classes():
    js = (REPO_ROOT / "src/front/static/mapping/js/mapping-autoassign.js").read_text(encoding="utf-8")
    assert js.count("!c.reference") == 3


def test_import_reports_iris_replaced_by_virtual_links():
    """A converted class takes the source IRI: tell the user the graph must be rebuilt."""
    js = JS.read_text(encoding="utf-8")

    assert "result.uri_renames" in js
    assert "rebuild the graph" in js.lower()
