"""Allowed values in the Studio panel, Data Quality page and OWL import (#261).

The real scripts run under node with a stubbed DOM.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
STATIC = REPO_ROOT / "src/front/static"

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is required"),
]

_PRELUDE = """
const fs = require('fs');
const vm = require('vm');
const emit = value => process.stdout.write(JSON.stringify(value));
console.log = () => {};
global.window = global;
global.addEventListener = () => {};
const elements = {};
const makeEl = () => ({
    dataset: {}, style: {}, innerHTML: '', textContent: '', value: '',
    classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    addEventListener() {}, setAttribute() {}, appendChild() {},
    querySelector: () => null, querySelectorAll: () => [],
});
global.document = {
    readyState: 'complete', documentElement: { dataset: {} }, body: makeEl(),
    getElementById: id => (elements[id] = elements[id] || makeEl()),
    createElement: () => {
        const el = makeEl();
        Object.defineProperty(el, 'textContent', { set(t) { this.innerHTML = escapeHtml(t); } });
        return el;
    },
    querySelector: () => null, querySelectorAll: () => [], dispatchEvent() {}, addEventListener() {},
};
const load = p => vm.runInThisContext(fs.readFileSync(p, 'utf8'), { filename: p });
const run = code => vm.runInThisContext(code);
"""

_PANEL = ["global/js/utils.js", "ontology/js/ontology-enum-values.js",
          "ontology/js/ontology-shared-panels.js"]


def _run(scripts, body):
    source = "\n".join(
        [
            _PRELUDE,
            *(f"load({json.dumps(str(STATIC / path))});" for path in scripts),
            f"(async () => {{ {body} }})();",
        ]
    )
    done = subprocess.run(
        ["node", "-e", source], capture_output=True, text=True, encoding="utf-8", timeout=30
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def _panel(attributes, body, *, classes=None, view_only=False):
    """Open entity 0 with *attributes*, run *body*, return what it emits."""
    classes = classes or [{"name": "Order", "dataProperties": attributes}]
    return _run(
        _PANEL,
        f"""
        const saved = [], notes = [];
        global.showNotification = text => notes.push(text);
        global.saveConfigToSession = () => saved.push(1);
        global.OB = {{ canEditOntology: () => {str(not view_only).lower()} }};
        global.OntologyState = {{ config: {{ classes: {json.dumps(classes)}, properties: [] }} }};
        run(`sharedPanelElement = null; sharedPanelEditType = 'entity'; sharedPanelEditIndex = 0;
             sharedPanelViewOnly = {str(view_only).lower()};
             sharedPanelOwnAttributes = OntologyState.config.classes[0].dataProperties
                 .map(p => EnumValues.toPanel(p));`);
        const stored = () => OntologyState.config.classes[0].dataProperties;
        const html = () => elements.sharedEntityAttributes.innerHTML;
        {body}
        """,
    )


STATUS = {
    "name": "status",
    "localName": "status",
    "uri": "http://t/#status",
    "label": "Status",
    "range": "string",
    "enumValues": [{"value": "open", "label": "Open"}, {"value": "closed"}],
}


class TestHelpers:
    def test_clean_drops_blanks_and_repeats_but_keeps_case(self):
        out = _run(
            _PANEL[:2],
            "emit(EnumValues.clean(['a', '', ' ', { value: 'a' }, { value: 'A', label: ' x ', junk: 1 }]))",
        )
        assert out == [{"value": "a"}, {"value": "A", "label": "x"}]

    @pytest.mark.parametrize(
        ("type_", "expected"),
        [("string", True), ("", True), ("xsd:string", True), ("integer", False), ("xsd:date", False)],
    )
    def test_only_text_attributes_offer_a_list(self, type_, expected):
        assert _run(_PANEL[:2], f"emit(EnumValues.supported({{ range: '{type_}' }}))") is expected

    def test_values_are_escaped_in_the_markup(self):
        out = _run(
            _PANEL[:2],
            """const attr = { enumOpen: true, enumValues: [{ value: '"><img src=x>' }] };
            emit([EnumValues.bodyHtml(attr, 0, false), EnumValues.bodyHtml(attr, 0, true)])""",
        )
        assert all("<img" not in html for html in out)


class TestPanelEditing:
    def test_unrelated_edit_keeps_the_list_and_other_fields(self):
        out = _panel([STATUS], "addSharedEntityAttribute(); emit(stored());")
        assert out == [STATUS]

    def test_adding_a_value_stores_it(self):
        out = _panel(
            [{"name": "status"}],
            """toggleSharedAttributeValues('own', 0);
            updateSharedAttributeValue(0, 0, 'value', ' open ');
            addSharedAttributeValue(0);
            emit({ stored: stored(), saves: saved.length });""",
        )
        assert out["stored"][0]["enumValues"] == [{"value": "open"}]
        assert out["saves"] == 1

    def test_unfinished_and_repeated_rows_are_never_stored(self):
        out = _panel(
            [STATUS],
            """addSharedAttributeValue(0);
            updateSharedAttributeValue(0, 2, 'value', 'open');
            emit({ stored: stored(), notes });""",
        )
        assert out["stored"][0]["enumValues"] == STATUS["enumValues"]
        assert "already in the list" in out["notes"][0]

    def test_removing_the_last_value_removes_the_list(self):
        out = _panel(
            [STATUS],
            """removeSharedAttributeValue(0, 0); removeSharedAttributeValue(0, 0);
            emit(stored());""",
        )
        assert "enumValues" not in out[0]

    def test_rename_keeps_the_list_and_drops_the_old_uri(self):
        out = _panel([STATUS], "updateSharedEntityAttribute(0, 'state'); emit(stored());")
        assert out[0]["name"] == out[0]["localName"] == "state"
        assert out[0]["enumValues"] == STATUS["enumValues"]
        assert "uri" not in out[0] and "label" not in out[0]

    def test_details_are_collapsed_by_default_and_not_persisted(self):
        out = _panel(
            [STATUS],
            """toggleSharedAttributeValues('own', 0);
            const collapsed = html();
            toggleSharedAttributeValueDetails(0, 0);
            const expanded = html();
            emit({ collapsed, expanded, stored: stored() });""",
        )
        assert 'class="panel-enum-details"' not in out["collapsed"]
        assert "panel-enum-summary" in out["collapsed"]
        assert 'class="panel-enum-details"' in out["expanded"]
        assert "panel-enum-summary" not in out["expanded"]
        assert out["stored"] == [STATUS]

    def test_opening_the_list_is_not_stored(self):
        out = _panel(
            [STATUS],
            "toggleSharedAttributeValues('own', 0); addSharedEntityAttribute(); emit(stored());",
        )
        assert "enumOpen" not in out[0]

    def test_view_only_shows_the_list_without_controls(self):
        out = _panel(
            [STATUS],
            """toggleSharedAttributeValues('own', 0);
            addSharedAttributeValue(0); removeSharedAttributeValue(0, 0);
            emit({ html: html(), stored: stored() });""",
            view_only=True,
        )
        assert "<code>open</code>" in out["html"]
        assert "addSharedAttributeValue" not in out["html"]
        assert out["stored"] == [STATUS]


class TestInheritedLists:
    CLASSES = [
        {"name": "Rush", "parent": "Mid", "dataProperties": []},
        {
            "name": "Mid",
            "parent": "Order",
            "dataProperties": [{"name": "status", "inherited": True, "inheritedFrom": "Order"}],
        },
        {"name": "Order", "dataProperties": [STATUS]},
    ]

    def test_list_comes_from_the_declaring_ancestor_once(self):
        out = _panel([], "emit(getSharedInheritedProperties('Mid'));", classes=self.CLASSES)
        assert [(p["name"], p["inheritedFrom"]) for p in out] == [("status", "Order")]
        assert out[0]["enumValues"] == STATUS["enumValues"]

    def test_inherited_list_is_read_only(self):
        out = _panel(
            [],
            """run(`sharedPanelInheritedAttributes = getSharedInheritedProperties('Mid')`);
            toggleSharedAttributeValues('inherited', 0);
            emit(html());""",
            classes=self.CLASSES,
        )
        assert "<code>open</code>" in out
        assert "updateSharedAttributeValue" not in out


class TestOtherPages:
    def test_owl_import_keeps_the_list_and_the_inherited_flag(self):
        out = _run(
            _PANEL[:2],
            f"""emit([EnumValues.carried({json.dumps(STATUS)}),
                EnumValues.carried({{ name: 'status', inherited: true, inheritedFrom: 'Order' }})])""",
        )
        assert out == [
            {"enumValues": STATUS["enumValues"]},
            {"inherited": True, "inheritedFrom": "Order"},
        ]
        js = (STATIC / "ontology/js/ontology-information.js").read_text(encoding="utf-8")
        assert js.count("...EnumValues.carried(attr)") == 2

    def test_data_quality_shows_derived_rules_without_actions(self):
        out = _run(
            ["global/js/utils.js", "ontology/js/ontology-dataquality.js"],
            """const m = window.DataQualityModule;
            m.derivedShapes = [{ id: 'enum_1', category: 'conformance', target_class: 'Order',
                property_path: 'status', label: '<b>must</b> be one of' }];
            m.renderAll();
            emit({ html: elements.dqListConformance.innerHTML, count: elements.dqBadgeConformance.textContent });""",
        )
        assert out["count"] == 1
        assert "From the attribute" in out["html"]
        assert "<button" not in out["html"] and "<b>" not in out["html"]

    def test_script_is_loaded_before_its_users(self):
        page = (REPO_ROOT / "src/front/templates/ontology.html").read_text(encoding="utf-8")
        helper = page.index("ontology/js/ontology-enum-values.js")
        assert helper < page.index("ontology/js/ontology-shared-panels.js")
        assert helper < page.index("ontology/js/ontology-information.js")
