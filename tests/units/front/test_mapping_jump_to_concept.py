"""Jump to concept: the search box on the Mapping canvas toolbar (#212).

The real script runs under node with a stubbed DOM.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
STATIC = REPO_ROOT / "src/front/static"
TEMPLATE = REPO_ROOT / "src/front/templates/partials/mapping/_mapping_visual.html"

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
    replaceChildren(...nodes) { this.children = nodes; }, select() { this.selected = true; },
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


ONTOLOGY = {
    "classes": [
        {"uri": NS + "OrderLine", "name": "OrderLine", "label": "Order line"},
        {"uri": NS + "Order", "name": "Order"},
        {"uri": NS + "Customer", "name": "Customer", "label": "Client"},
        {"uri": NS + "Activity", "name": "Activity"},
        {"uri": OTHER + "Activity", "name": "Activity"},
        {"name": "NoIri"},
    ],
    "properties": [
        {"uri": NS + "orders", "name": "orders", "type": "ObjectProperty"},
        {"uri": NS + "places", "name": "places", "range": "Order"},
        {"uri": NS + "ships", "name": "ships"},
        {"uri": NS + "orderDate", "name": "orderDate", "type": "DatatypeProperty"},
        {"uri": NS + "total", "name": "total", "range": "xsd:decimal"},
    ],
}


def _box(body, ontology=ONTOLOGY):
    """Run *body* with the search box; ``log`` records jumps and messages."""
    return _run(
        ["global/js/utils.js", "mapping/js/mapping-design.js"],
        f"""
        const log = [];
        global.MappingState = {{ initialized: true, loadedOntology: {json.dumps(ontology)} }};
        global.showNotification = message => log.push(['notify', message]);
        focusMappingItem = (type, uri) => log.push([type, uri]);
        const box = elements.mappingJumpInput;
        const enter = text => {{
            box.value = text;
            box.listeners.keydown({{ key: 'Enter', preventDefault() {{}} }});
        }};
        const input = (text, inputType) => {{
            box.value = text;
            box.listeners.input({{ inputType }});
        }};
        const options = () => {{
            box.listeners.focus();
            return elements.mappingJumpOptions.children.map(o => [o.value, o.label]);
        }};
        {body}
        """,
    )


def test_toolbar_has_a_labelled_search_box_with_suggestions():
    html = TEMPLATE.read_text(encoding="utf-8")
    tag = html[html.index('id="mappingJumpInput"') :].split(">")[0]
    assert 'list="mappingJumpOptions"' in tag
    assert 'aria-label="Jump to concept"' in tag
    assert '<datalist id="mappingJumpOptions">' in html


def test_suggestions_are_the_entities_and_relationships_of_the_ontology():
    assert _box("emit(options());") == [
        ["Order line", f"Entity · {NS}OrderLine"],
        ["Order", f"Entity · {NS}Order"],
        ["Client", f"Entity · {NS}Customer"],
        # The same name in two namespaces: the IRI tells them apart.
        [f"Activity ({NS}Activity)", f"Entity · {NS}Activity"],
        [f"Activity ({OTHER}Activity)", f"Entity · {OTHER}Activity"],
        ["orders", f"Relationship · {NS}orders"],
        ["places", f"Relationship · {NS}places"],
        ["ships", f"Relationship · {NS}ships"],
    ]


def test_suggestions_follow_the_ontology():
    body = "options(); MappingState.loadedOntology.classes = []; emit(options().map(o => o[0]));"
    assert _box(body) == ["orders", "places", "ships"]


@pytest.mark.parametrize(
    ("text", "target"),
    [
        (
            "order",
            ["entity", NS + "Order"],
        ),  # exact before "Order line", which comes first
        ("ORDER L", ["entity", NS + "OrderLine"]),
        ("client", ["entity", NS + "Customer"]),
        ("customer", ["entity", NS + "Customer"]),  # by name when the label differs
        ("  lace ", ["relationship", NS + "places"]),
        (
            "s",
            ["relationship", NS + "ships"],
        ),  # its start before "Customer", which has an s
        ("other.example/", ["entity", OTHER + "Activity"]),
        (OTHER + "Activity", ["entity", OTHER + "Activity"]),
        (f"Activity ({OTHER}Activity)", ["entity", OTHER + "Activity"]),
    ],
)
def test_enter_jumps_to_the_best_match(text, target):
    assert _box(f"enter({json.dumps(text)}); emit(log);") == [target]


def test_enter_without_a_match_says_so():
    log = _box("enter('orderDate'); enter('   '); emit(log);")
    assert log == [["notify", 'No entity or relationship matches "orderDate"']]


def test_part_of_the_shared_namespace_is_not_a_match():
    log = _box("enter('exam'); emit(log);")
    assert log == [["notify", 'No entity or relationship matches "exam"']]


def test_picking_a_suggestion_jumps_but_typing_does_not():
    log = _box(
        "input('Order', 'insertText'); log.push('typed');"
        " input('Order', 'insertReplacementText'); input('', undefined); emit(log);"
    )
    assert log == ["typed", ["entity", NS + "Order"]]


def test_no_ontology_loaded():
    out = _box(
        "MappingState.loadedOntology = null; const list = options(); enter('order');"
        " emit({ list, log });"
    )
    assert out["list"] == []
    assert out["log"] == [["notify", 'No entity or relationship matches "order"']]
