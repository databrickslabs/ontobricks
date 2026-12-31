"""Mapping Diagnostics rows open the failing item on the Visual canvas (#212).

The real scripts run under node with a stubbed DOM and d3, so these tests cover
the row markup, the hand-over from the dialog and the canvas focus.
"""

import json
import re
import shutil
import subprocess
from html import unescape
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
STATIC = REPO_ROOT / "src/front/static"

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is required"),
]

NS = "https://example.org/"
OTHER = "https://other.example/"

_PRELUDE = """
const fs = require('fs');
const vm = require('vm');
const emit = value => process.stdout.write(JSON.stringify(value));
console.log = () => {};
global.window = global;
global.addEventListener = () => {};
global.CSS = { escape: text => text };
global.sessionStorage = { getItem: () => null, setItem: () => {} };
const elements = {};
const makeEl = () => ({
    dataset: {}, style: {}, innerHTML: '', textContent: '', className: '',
    clientWidth: 1000, clientHeight: 600, listeners: {}, children: [],
    classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    addEventListener(type, fn) { this.listeners[type] = fn; },
    appendChild(node) { this.innerHTML += escapeHtml(node.text); },
    querySelector: () => null, querySelectorAll: () => [], setAttribute() {},
});
const ready = [];
global.document = {
    readyState: 'complete', documentElement: { dataset: {} }, body: makeEl(),
    getElementById: id => (elements[id] = elements[id] || makeEl()),
    createElement: makeEl, createTextNode: text => ({ text: String(text) }),
    querySelector: () => null, querySelectorAll: () => [], dispatchEvent() {},
    addEventListener: (type, fn) => { if (type === 'DOMContentLoaded') ready.push(fn); },
};
const load = p => vm.runInThisContext(fs.readFileSync(p, 'utf8'), { filename: p });
"""


def _run(scripts, body):
    source = "\n".join(
        [
            _PRELUDE,
            *(f"load({json.dumps(str(STATIC / path))});" for path in scripts),
            f"(async () => {{ {body} }})();",
        ]
    )
    done = subprocess.run(
        ["node", "-e", source],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


# --- Dialog -------------------------------------------------------------------


def _dialog(entities=(), relationships=(), after=""):
    data = {
        "success": True,
        "summary": {"total": 1},
        "entities": list(entities),
        "relationships": list(relationships),
    }
    return _run(
        ["global/js/utils.js", "mapping/js/mapping-diagnostics.js"],
        f"""
        global.location = {{ search: '', hash: '' }};
        global.fetch = async () => ({{ ok: true, json: async () => ({json.dumps(data)}) }});
        const log = [];
        global.bootstrap = {{ Modal: {{ getOrCreateInstance: () => ({{ hide: () => log.push('hide') }}) }} }};
        global.focusMappingItem = (...args) => log.push(args);
        ready.forEach(fn => fn());
        await MappingDiagnostics.run();
        {after}
        emit({{
            entities: elements.diagEntitiesBody.innerHTML,
            relationships: elements.diagRelationshipsBody.innerHTML,
            log,
        }});
        """,
    )


def _jump_data(html):
    return [
        tuple(unescape(value) for value in match)
        for match in re.findall(
            r'data-jump-type="([^"]*)" data-jump-uri="([^"]*)" data-jump-label="([^"]*)"', html
        )
    ]


def test_each_entity_and_relationship_row_has_a_jump_button():
    out = _dialog(
        [{"status": "error", "ontology_class": NS + "Customer", "label": "Customer"}],
        [{"status": "warning", "property": NS + "places", "label": "places"}],
    )
    assert _jump_data(out["entities"]) == [("entity", NS + "Customer", "Customer")]
    assert _jump_data(out["relationships"]) == [("relationship", NS + "places", "places")]


def test_jump_button_is_outside_the_collapsible_header():
    html = _dialog([{"status": "error", "ontology_class": NS + "C", "label": "C"}])["entities"]
    header = html[html.index('class="diag-item-header"') : html.index("diag-jump-btn")]
    assert header.count("<div") - header.count("</div>") == -1


def test_row_without_an_iri_has_no_jump_button():
    out = _dialog([{"status": "error", "ontology_class": "", "label": "Unknown"}])
    assert "diag-jump-btn" not in out["entities"]


def test_jump_button_escapes_the_iri_and_label():
    label = 'A" onclick="alert(1)'
    html = _dialog([{"status": "error", "ontology_class": NS + '"x', "label": label}])["entities"]
    assert _jump_data(html) == [("entity", NS + '"x', label)]
    assert 'onclick="' not in html


def test_click_closes_the_dialog_before_showing_the_item():
    out = _dialog(
        [{"status": "error", "ontology_class": NS + "C", "label": "C"}],
        after=f"""
        const btn = {{ dataset: {{ jumpType: 'entity', jumpUri: '{NS}C', jumpLabel: 'C' }} }};
        const click = target => elements.diagResults.listeners.click({{ target }});
        click({{ closest: () => null }});
        click({{ closest: () => btn }});
        log.push('hidden');
        elements.mappingDiagnosticsModal.listeners['hidden.bs.modal']();
        """,
    )
    assert out["log"] == ["hide", "hidden", ["entity", NS + "C", "C"]]


# --- Canvas -------------------------------------------------------------------

ONTOLOGY = {
    "classes": [
        {"uri": OTHER + "Customer", "name": "Customer"},
        {"uri": NS + "Customer", "name": "Customer"},
        {"uri": NS + "Order", "name": "Order"},
    ],
    "properties": [
        {"uri": NS + "ships", "name": "ships"},
        {"uri": NS + "places", "name": "places"},
    ],
}


def _canvas(body):
    """Run *body* on a drawn canvas; ``log`` records what the page did."""
    return _run(
        ["global/js/utils.js", "mapping/js/mapping-design.js"],
        f"""
        const log = [];
        const identity = {{
            translate: (x, y) => ({{ scale: k => ({{ x, y, k }}) }}),
        }};
        const none = {{ classed: () => none, filter: () => none }};
        global.d3 = {{ zoomIdentity: identity, selectAll: () => none }};
        global.MappingState = {{ initialized: true, loadedOntology: {json.dumps(ONTOLOGY)} }};
        global.showNotification = message => log.push(['notify', message]);
        global.section = 'sync';
        global.SidebarNav = {{
            getActiveSection: () => section, switchTo: name => log.push(['section', name]),
        }};
        resizeMapSvg = () => {{}};
        MappingStudioTabs.show = tab => log.push(['tab', tab]);
        loadEntityPanelContent = uri => log.push(['entity panel', uri]);
        loadRelationshipPanelContent = prop => log.push(['relationship panel', prop.uri]);
        const customer = {{ uri: '{NS}Customer', x: 100, y: 200 }};
        const order = {{ uri: '{NS}Order', x: 300, y: 400 }};
        const child = {{ uri: '{NS}Vip', x: 900, y: 900 }};
        mappingMapNodes = [customer, order, child];
        mappingMapZoom = {{ transform: 'transform' }};
        mappingMapSvg = {{
            transition: () => ({{ duration: () => ({{ call: (_, t) => log.push(['centre', t]) }}) }}),
            selectAll: () => ({{ data: () => [
                {{ uri: '{NS}places', source: child, target: order, inherited: true }},
                {{ uri: '{NS}places', source: customer, target: order }},
            ] }}),
        }};
        {body}
        emit(log);
        """,
    )


def _centred_on(x, y):
    return ["centre", {"x": 500 - x * 1.2, "y": 300 - y * 1.2, "k": 1.2}]


def test_entity_is_opened_and_centred_once_the_canvas_is_ready():
    log = _canvas(
        f"focusMappingItem('entity', '{NS}Customer'); log.push('drawn'); applyMappingFocus();"
    )
    # The other Customer comes first in the ontology: the IRI must decide.
    assert log == [
        ["tab", "visual"],
        "drawn",
        ["entity panel", NS + "Customer"],
        _centred_on(100, 200),
    ]


def test_relationship_is_centred_between_the_ends_of_its_own_link():
    log = _canvas(f"focusMappingItem('relationship', '{NS}places'); applyMappingFocus();")
    assert log[1:] == [["relationship panel", NS + "places"], _centred_on(200, 300)]


def test_opens_the_prepare_section_first_when_on_another_one():
    log = _canvas(f"section = 'initialize'; focusMappingItem('entity', '{NS}Order');")
    assert log == [["section", "sync"], ["tab", "visual"]]


def test_focus_survives_a_redraw_without_reopening_the_panel():
    # The schema-drift check redraws the canvas after the first paint.
    log = _canvas(
        f"focusMappingItem('entity', '{NS}Order'); applyMappingFocus(); log.length = 0; applyMappingFocus();"
    )
    assert log == [_centred_on(300, 400)]


def test_focus_ends_when_another_item_is_opened_or_the_panel_is_closed():
    for leave in (
        f"openEntityMappingFromDesign({{ uri: '{NS}Order' }});",
        "releaseMappingPanel();",
    ):
        log = _canvas(
            f"focusMappingItem('entity', '{NS}Customer'); applyMappingFocus(); {leave}"
            " log.length = 0; applyMappingFocus();"
        )
        assert log == []


def test_item_missing_from_the_ontology_is_reported():
    # Diagnostics lists mappings whose class or property has been deleted.
    log = _canvas(
        f"focusMappingItem('entity', '{NS}Gone', 'Gone'); applyMappingFocus(); applyMappingFocus();"
    )
    assert log == [["tab", "visual"], ["notify", '"Gone" is no longer in the ontology']]


def test_missing_item_is_reported_when_the_ontology_has_no_entities():
    # The first drawing of the canvas stops early when there is nothing to draw.
    log = _canvas(
        f"""
        MappingState.loadedOntology = {{ classes: [], properties: [] }};
        focusMappingItem('entity', '{NS}Gone', 'Gone');
        await initMappingDesigner();
        """
    )
    assert log == [["tab", "visual"], ["notify", '"Gone" is no longer in the ontology']]


def test_panel_opened_by_iri_only_finds_that_item():
    log = _canvas(f"openRelationshipMappingFromDesign({{ uri: '{NS}places' }});")
    assert log == [["relationship panel", NS + "places"]]
