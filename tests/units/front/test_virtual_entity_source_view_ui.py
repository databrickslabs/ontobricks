"""Studio shows a virtual entity's source content (disabled), read at display time.

Source contracts: the panel opens the source view for a reference class, renders
its Model, Behaviour, Links and attributes read-only, takes the constraints from
the source, and keeps source-only parents and constraint names visible.
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
PANELS_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-shared-panels.js"

needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="node required")


def _js() -> str:
    return PANELS_JS.read_text(encoding="utf-8")


def _function(js: str, header: str) -> str:
    start = js.index(header)
    nxt = re.search(r"\n(?:async )?function \w+|\n\}\n", js[start + len(header):])
    end = start + len(header) + nxt.start() if nxt else len(js)
    return js[start:end]


def test_view_fetches_the_source_entity_for_a_virtual_class():
    body = _function(_js(), "async function openEntityPanelForView(")
    assert "local.reference ? await _withSourceView(local) : local" in body


def test_source_view_calls_the_read_only_endpoint_and_keeps_nothing():
    body = _function(_js(), "async function _withSourceView(")
    assert "/ontology/entity-import/source-entity?name=" in body
    assert "value == null" in body  # fields the source lacks are dropped, not kept stale
    assert "_sourceError" in body  # failure shows the local copy with a notice


def test_failed_source_read_shows_a_warning_notice():
    form = _function(_js(), "async function renderEntityForm(")
    assert "cls._sourceError" in form
    assert "Could not read the source context" in form


def test_virtual_entity_constraints_come_from_the_source_not_this_context():
    form = _function(_js(), "async function renderEntityForm(")
    assert "cls?.reference" in form
    assert "_constraintValues(cls._sourceConstraints" in form
    assert "/ontology/constraints/list" in form  # still used for local classes


def test_constraint_values_helper_reads_disjoint_and_equivalent():
    helper = _function(_js(), "function _constraintValues(")
    assert "c.className === className" in helper
    assert "disjointClasses" in helper and "equivalentClasses" in helper


def test_source_only_names_stay_selectable_in_the_constraint_pickers():
    js = _js()
    form = _function(js, "async function renderEntityForm(")
    assert "sourceOnlyOptions" in form
    assert form.count("${otherClassOptions}${sourceOnlyOptions}") == 2


def test_source_parent_is_shown_when_this_context_does_not_hold_it():
    form = _function(_js(), "async function renderEntityForm(")
    assert "sourceParentOption" in form
    assert "${sourceParentOption}" in form


def _inherited_block(js: str) -> str:
    start = js.index("/**\n * Read the source attributes of every virtual class")
    end = js.index("// =====================================================\n// ENTITY PANEL FUNCTIONS", start)
    return js[start:end]


def test_inherited_attributes_read_a_virtual_ancestor_from_its_source():
    block = _inherited_block(_js())
    assert "parentEntity.reference && sharedPanelVirtualAncestorAttrs.has(parentName)" in block
    assert "await _withSourceView(entity)" in block


@pytest.mark.parametrize("header", [
    "async function openEntityPanelForEdit(",
    "async function openEntityPanelForView(",
])
def test_both_panel_openers_prefetch_the_virtual_ancestors(header):
    body = _function(_js(), header)
    assert "await _prefetchVirtualAncestors(cls.parent)" in body


def test_changing_the_parent_prefetches_the_new_virtual_ancestors():
    body = _function(_js(), "async function onSharedEntityParentChange(")
    assert "await _prefetchVirtualAncestors(parentName)" in body


@needs_node
def test_child_of_a_virtual_entity_inherits_the_source_attributes():
    js = _js()
    helper = PANELS_JS.with_name("ontology-enum-values.js").read_text(encoding="utf-8")
    script = (
        "global.window = global;\n" + helper + "\n"
        "let OntologyState = { config: { classes: ["
        "{ name: 'Person', parent: '', dataProperties: [{ name: 'fullName' }] },"
        "{ name: 'Customer', parent: 'Person', reference: true, dataProperties: [] },"
        "{ name: 'Local', parent: 'Customer', dataProperties: [] }"
        "] } };\n"
        "let sharedPanelVirtualAncestorAttrs = new Map();\n"
        "let calls = [];\n"
        "async function _withSourceView(local) { calls.push(local.name);"
        " return { dataProperties: [{ name: 'email' }] }; }\n"
        + _inherited_block(js)
        + "\n(async () => {"
        " await _prefetchVirtualAncestors('Customer');"
        " const inherited = getSharedInheritedProperties('Customer');"
        " await _prefetchVirtualAncestors('Customer');"
        " process.stdout.write(JSON.stringify({ inherited, calls }));"
        "})();"
    )
    done = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout)
    assert result["inherited"] == [
        {"name": "fullName", "inheritedFrom": "Person"},
        {"name": "email", "inheritedFrom": "Customer"},
    ]
    assert result["calls"] == ["Customer"]  # fetched once; the local parent is never fetched
