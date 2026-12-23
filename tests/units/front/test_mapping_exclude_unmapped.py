"""Bulk "Exclude unmapped" must select exactly the terms Build still needs.

Issue #143: mapping a large imported ontology (BFO, CCO) leaves dozens or
hundreds of unmapped classes, and Build refuses to run while any active term is
unmapped. Excluding them one at a time is the only route today.

The selection rule lives in one shared, pure helper
(``computeUnmappedExcludeTargets`` in ``mapping-core.js``) so the Manual pane
and Mapping Studio cannot drift. These tests run it under node; the two
surfaces are checked as text contracts.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_JS = REPO_ROOT / "src/front/static/global/js/mapping-core.js"
DESIGN_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-design.js"
MANUAL_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-manual.js"
VISUAL_HTML = REPO_ROOT / "src/front/templates/partials/mapping/_mapping_visual.html"

needs_node = pytest.mark.skipif(
    shutil.which("node") is None, reason="node is required to run the frontend module"
)

_PRELUDE = """
const fs = require('fs');
const vm = require('vm');
global.window = global;
global.addEventListener = () => {};
global.document = {
    readyState: 'complete',
    getElementById: () => null,
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
};
const load = (p) => vm.runInThisContext(fs.readFileSync(p, 'utf8'), { filename: p });
console.log = () => {};
console.warn = () => {};
"""


def _targets(classes, properties, entity_mappings):
    """Run computeUnmappedExcludeTargets under node and return its result."""
    body = f"""
    const out = computeUnmappedExcludeTargets(
        {json.dumps(classes)},
        {json.dumps(properties)},
        {json.dumps(entity_mappings)}
    );
    process.stdout.write(JSON.stringify(out));
    """
    loads = f"load({json.dumps(str(CORE_JS))});"
    script = (
        f"{_PRELUDE}\n{loads}\n(async () => {{\n{body}\n}})()"
        ".catch(e => { process.stderr.write(String(e && e.stack || e));"
        " process.exit(1); });"
    )
    completed = subprocess.run(
        ["node", "-e", script], capture_output=True, text=True, timeout=30
    )
    assert completed.returncode == 0, completed.stderr
    return json.loads(completed.stdout)


def _cls(uri, name, **extra):
    return {"uri": uri, "name": name, **extra}


def _prop(uri, name, domain, range_, **extra):
    return {
        "uri": uri,
        "name": name,
        "domain": domain,
        "range": range_,
        "type": "ObjectProperty",
        **extra,
    }


MAPPED = {"ontology_class": "#Mapped", "sql_query": "SELECT 1 FROM t"}


@needs_node
class TestComputeUnmappedExcludeTargets:
    def test_selects_classes_without_a_mapping_sql(self):
        out = _targets(
            [_cls("#Mapped", "Mapped"), _cls("#Unmapped", "Unmapped")],
            [],
            [MAPPED],
        )
        assert out["entityUris"] == ["#Unmapped"]

    def test_an_empty_sql_query_counts_as_unmapped(self):
        # A stub entry left behind by unmap keeps the class out of Build only
        # once it is excluded, so it must still be a target.
        out = _targets(
            [_cls("#Stub", "Stub")],
            [],
            [{"ontology_class": "#Stub", "sql_query": ""}],
        )
        assert out["entityUris"] == ["#Stub"]

    def test_cascades_to_properties_touching_an_unmapped_class(self):
        out = _targets(
            [_cls("#A", "A"), _cls("#Unmapped", "Unmapped")],
            [
                _prop("#p1", "p1", "A", "Unmapped"),
                _prop("#p2", "p2", "Unmapped", "A"),
            ],
            [{"ontology_class": "#A", "sql_query": "SELECT 1"}],
        )
        assert out["entityUris"] == ["#Unmapped"]
        assert sorted(out["relationshipUris"]) == ["#p1", "#p2"]

    def test_a_mapped_property_is_cascaded_too(self):
        # The spec is "object properties whose domain or range is in that
        # set", mapped or not - a mapped edge onto an excluded class is
        # dangling, and Include excluded reverses it.
        out = _targets(
            [_cls("#Unmapped", "Unmapped")],
            [_prop("#p1", "p1", "Unmapped", "Unmapped")],
            [{"property": "#p1", "sql_query": "SELECT 1"}],
        )
        assert out["relationshipUris"] == ["#p1"]

    def test_a_property_between_two_mapped_classes_is_left_alone(self):
        out = _targets(
            [_cls("#A", "A"), _cls("#B", "B")],
            [_prop("#p1", "p1", "A", "B")],
            [
                {"ontology_class": "#A", "sql_query": "SELECT 1"},
                {"ontology_class": "#B", "sql_query": "SELECT 2"},
            ],
        )
        assert out == {"entityUris": [], "relationshipUris": []}

    def test_already_excluded_items_are_not_counted_again(self):
        # p1 hangs off an already-excluded class, so the Manual pane already
        # renders it under Excluded; counting it would promise a change that
        # does not happen. p2 is excluded in its own right.
        out = _targets(
            [_cls("#Gone", "Gone", excluded=True), _cls("#Unmapped", "Unmapped")],
            [
                _prop("#p1", "p1", "Gone", "Unmapped"),
                _prop("#p2", "p2", "Unmapped", "Gone", excluded=True),
            ],
            [],
        )
        assert out["entityUris"] == ["#Unmapped"]
        assert out["relationshipUris"] == []

    def test_a_property_newly_orphaned_by_this_action_is_counted(self):
        out = _targets(
            [_cls("#A", "A"), _cls("#Unmapped", "Unmapped")],
            [_prop("#p1", "p1", "A", "Unmapped")],
            [{"ontology_class": "#A", "sql_query": "SELECT 1"}],
        )
        assert out["entityUris"] == ["#Unmapped"]
        assert out["relationshipUris"] == ["#p1"]

    def test_virtual_reference_classes_are_not_targets(self):
        out = _targets([_cls("#Virtual", "Virtual", reference=True)], [], [])
        assert out == {"entityUris": [], "relationshipUris": []}

    def test_matches_on_local_name_as_well_as_name(self):
        out = _targets(
            [{"uri": "#U", "localName": "U"}],
            [_prop("#p1", "p1", "U", "U")],
            [],
        )
        assert out["entityUris"] == ["#U"]
        assert out["relationshipUris"] == ["#p1"]

    def test_a_second_pass_finds_nothing(self):
        classes = [_cls("#A", "A"), _cls("#Unmapped", "Unmapped")]
        properties = [_prop("#p1", "p1", "A", "Unmapped")]
        mappings = [{"ontology_class": "#A", "sql_query": "SELECT 1"}]
        first = _targets(classes, properties, mappings)
        assert first["entityUris"] == ["#Unmapped"]
        assert first["relationshipUris"] == ["#p1"]

        # After the exclusion lands, every target is flagged excluded, so the
        # action is idempotent and a second click reports nothing to do.
        for cls in classes:
            if cls["uri"] in first["entityUris"]:
                cls["excluded"] = True
        for prop in properties:
            if prop["uri"] in first["relationshipUris"]:
                prop["excluded"] = True
        assert _targets(classes, properties, mappings) == {
            "entityUris": [],
            "relationshipUris": [],
        }

    def test_empty_inputs_are_safe(self):
        assert _targets([], [], []) == {"entityUris": [], "relationshipUris": []}


class TestStudioSurface:
    def test_studio_exposes_exclude_unmapped_next_to_auto_exclude(self):
        html = VISUAL_HTML.read_text(encoding="utf-8")
        assert 'id="mappingExcludeUnmapped"' in html
        assert 'onclick="excludeUnmappedAll()"' in html

    def test_studio_action_confirms_the_count_before_applying(self):
        js = DESIGN_JS.read_text(encoding="utf-8")
        start = js.index("async function excludeUnmappedAll()")
        action = js[start : js.index("\n/**", start)]
        assert "computeUnmappedExcludeTargets(" in action
        assert "showConfirmDialog({" in action
        assert action.index("showConfirmDialog") < action.index("applyBulkExclude(")

    def test_bulk_exclude_posts_to_the_existing_bulk_endpoint(self):
        js = DESIGN_JS.read_text(encoding="utf-8")
        helper = js[js.index("async function applyBulkExclude(") :]
        helper = helper[: helper.index("async function excludeUnmappedAll()")]
        assert helper.count("fetch('/mapping/exclude'") == 2
        assert "item_type: 'entity'" in helper
        assert "item_type: 'relationship'" in helper
        assert "markExcludedLocally(entityUris, relationshipUris)" in helper


class TestManualSurface:
    def test_button_lives_on_the_not_mapped_root_node_only(self):
        js = MANUAL_JS.read_text(encoding="utf-8")
        render = js[js.index("renderRootNode: function(") :]
        render = render[: render.index("renderCategoryNode: function(")]
        assert "status === 'not-assigned'" in render
        assert 'id="manualExcludeUnmapped"' in render

    def test_manual_action_confirms_then_posts_both_item_types(self):
        js = MANUAL_JS.read_text(encoding="utf-8")
        action = js[js.index("excludeUnmapped: async function()") :]
        action = action[: action.index("toggleNode: function(")]
        assert "showConfirmDialog({" in action
        assert action.index("showConfirmDialog") < action.index(
            "fetch('/mapping/exclude'"
        )
        assert action.count("postExclude(") == 2
        assert "markExcludedLocally(entityUris, relationshipUris)" in action
        assert "this.refresh()" in action

    def test_manual_tree_reuses_the_shared_selection_rule(self):
        js = MANUAL_JS.read_text(encoding="utf-8")
        tree = js[
            js.index("buildTree: function()") : js.index("renderRootNode: function(")
        ]
        assert "computeUnmappedExcludeTargets(" in tree
