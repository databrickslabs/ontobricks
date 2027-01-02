"""Studio term picker (#285): OntologyTermPicker helpers and its Add Entity /
Add Relationship wiring, executed with node, plus source contracts."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
PAIRS_JS = REPO_ROOT / "src/front/static/global/js/property-pairs.js"
STATIC = REPO_ROOT / "src/front/static/ontology"
PICKER_JS = STATIC / "js/ontology-term-picker.js"
ENTITY_JS = STATIC / "js/ontology-entity-import.js"
MAP_JS = STATIC / "js/ontology-map.js"
PANELS_JS = STATIC / "js/ontology-shared-panels.js"
ONTOLOGY_HTML = REPO_ROOT / "src/front/templates/ontology.html"
MODAL_HTML = REPO_ROOT / "src/front/templates/partials/ontology/_ontology_entity_import_modal.html"

needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="node required")

BASE = "http://test.org/onto#"
FOAF_AGENT = "http://xmlns.com/foaf/0.1/Agent"
FIBO = "https://spec.edmcouncil.org/fibo/ontology/FND/Parties/Parties/"
CRM_CUSTOMER = "http://crm.org/onto#Customer"

CONFIG = {
    "base_uri": BASE,
    "prefixes": {"fibo-pty": FIBO},
    "classes": [
        {"name": "Customer", "label": "Customer", "uri": f"{BASE}Customer"},
        {"name": "Person", "label": "Person", "uri": f"{BASE}Person",
         "parent": "Agent", "parent_uri": FOAF_AGENT},
        {"name": "Order", "label": "Order"},
        {"name": "Party", "label": "party", "uri": f"{FIBO}Party"},
        {"name": "CrmCustomer", "label": "Customer", "uri": CRM_CUSTOMER,
         "importedFrom": {"domain": "CRM"}, "reference": True},
        {"name": "Customer2", "label": "Customer copy", "uri": f"{BASE}Customer"},
    ],
    "properties": [
        {"name": "places", "label": "places", "uri": f"{BASE}places",
         "type": "ObjectProperty", "domain": "Customer", "range": "Order"},
        {"name": "hasParty", "label": "has party", "uri": f"{FIBO}hasParty",
         "type": "ObjectProperty", "domain": "", "range": "",
         "importedFrom": {"domain": "FIBO"}},
        {"name": "hasRole", "label": "has role", "uri": f"{BASE}hasRole",
         "type": "ObjectProperty", "domain": "Person", "range": ""},
        {"name": "email", "label": "email", "uri": f"{BASE}email",
         "type": "DatatypeProperty", "domain": "Customer", "range": "string"},
    ],
}


def _node(script):
    done = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------

_PURE = """
const fs = require('fs');
global.window = global;
eval(fs.readFileSync(__PAIRS__, 'utf8'));
eval(fs.readFileSync(__PICKER__, 'utf8'));
const TP = OntologyTermPicker;
const config = __CONFIG__;
const idx = TP.buildIndex(config);
const iris = list => list.map(e => e.iri);
const byIri = iri => idx.entries.find(e => e.iri === iri);
process.stdout.write(JSON.stringify((() => { __BODY__ })()));
"""


def _pure(body):
    return _node(
        _PURE.replace("__PICKER__", json.dumps(str(PICKER_JS)))
        .replace("__PAIRS__", json.dumps(str(PAIRS_JS)))
        .replace("__CONFIG__", json.dumps(CONFIG))
        .replace("__BODY__", body)
    )


@needs_node
def test_search_matches_label_prefix():
    found = _pure("return iris(TP.search(idx, 'cust', { kinds: ['class'] }));")
    assert set(found[:2]) == {f"{BASE}Customer", CRM_CUSTOMER}


@needs_node
def test_non_string_labels_do_not_break_search():
    config = {
        "base_uri": BASE,
        "classes": [
            {"name": "Invoice", "label": 42, "uri": f"{BASE}Invoice"},
            {"name": "Payment", "label": {"en": "Payment"}, "uri": f"{BASE}Payment"},
            {"name": "Refund", "label": None, "uri": f"{BASE}Refund"},
        ],
        "properties": [
            {"name": "pays", "label": ["pays"], "uri": f"{BASE}pays", "type": "ObjectProperty"},
        ],
    }
    script = (
        _PURE.replace("__PICKER__", json.dumps(str(PICKER_JS)))
        .replace("__PAIRS__", json.dumps(str(PAIRS_JS)))
        .replace("__CONFIG__", json.dumps(config))
        .replace(
            "__BODY__",
            "return [iris(TP.search(idx, 'pay')), idx.entries.map(e => e.label)];",
        )
    )
    found, labels = _node(script)
    assert set(found) == {f"{BASE}Payment", f"{BASE}pays"}
    assert labels == ["Invoice", "Payment", "Refund", "pays"]


@needs_node
def test_search_ranks_exact_local_name_first():
    assert _pure("return iris(TP.search(idx, 'order'))[0];") == f"{BASE}Order"


@needs_node
def test_search_matches_iri_substring():
    found = _pure("return iris(TP.search(idx, 'edmcouncil', { kinds: ['relationship'] }));")
    assert found == [f"{FIBO}hasParty"]


@needs_node
def test_search_matches_prefix_and_local_name():
    assert _pure("return iris(TP.search(idx, 'fibo-pty:hasP'));") == [f"{FIBO}hasParty"]
    assert _pure("return iris(TP.search(idx, 'foaf:agent'));") == [FOAF_AGENT]
    assert _pure(f"return byIri('{BASE}Customer').curie;") == ":Customer"


@needs_node
def test_search_filters_by_kind():
    kinds = _pure("return [...new Set(TP.search(idx, 'a', { kinds: ['class'] }).map(e => e.kind))];")
    assert kinds == ["class"]


@needs_node
def test_search_respects_limit():
    assert _pure("return TP.search(idx, 'o', { limit: 2 }).length;") == 2


@needs_node
def test_empty_query_and_no_match_return_nothing():
    assert _pure("return [TP.search(idx, '   '), TP.search(idx, 'zzz-unknown')];") == [[], []]


@needs_node
def test_selected_class_and_property_keep_their_original_iri():
    got = _pure(f"""
        const party = byIri('{FIBO}hasParty');
        return {{ agent: byIri('{FOAF_AGENT}').iri, order: byIri('{BASE}Order').iri,
                 partyIri: party.iri, sameObject: party.item === config.properties[1] }};
    """)
    assert got == {"agent": FOAF_AGENT, "order": f"{BASE}Order",
                   "partyIri": f"{FIBO}hasParty", "sameObject": True}


@needs_node
def test_duplicate_iri_is_listed_once():
    got = _pure(f"""
        const hits = idx.entries.filter(e => e.iri === '{BASE}Customer');
        return {{ count: hits.length, name: hits[0].name, duplicates: hits[0].duplicates }};
    """)
    assert got == {"count": 1, "name": "Customer", "duplicates": 1}


@needs_node
def test_same_label_with_different_iris_is_flagged_ambiguous():
    got = _pure(f"return [byIri('{BASE}Customer').ambiguous, byIri('{CRM_CUSTOMER}').ambiguous,"
                f" byIri('{BASE}Order').ambiguous];")
    assert got == [True, True, False]


@needs_node
def test_datatype_properties_are_not_relationship_terms():
    assert _pure("return idx.entries.some(e => e.name === 'email');") is False


@needs_node
def test_entry_source_distinguishes_local_context_and_vocabulary():
    got = _pure(f"return [byIri('{BASE}Customer').source.type, byIri('{CRM_CUSTOMER}').source.type,"
                f" byIri('{FIBO}Party').source.type];")
    assert got == ["local", "context", "external"]


@needs_node
def test_class_reuse_verdicts():
    got = _pure(f"""
        const named = JSON.parse(JSON.stringify(config));
        named.classes.push({{ name: 'AGENT', uri: '{BASE}AGENT' }});
        const taken = TP.buildIndex(named).entries.find(e => e.iri === '{FOAF_AGENT}');
        return [TP.classReuse(byIri('{BASE}Customer'), config),
                TP.classReuse(byIri('{FOAF_AGENT}'), config),
                byIri('{FOAF_AGENT}').referencedBy,
                TP.classReuse(taken, named)];
    """)
    assert got == ["existing", "create", ["Person"], "name-taken"]


@needs_node
def test_relationship_reuse_adds_a_second_pair():
    """Another pair is added to the ones the relationship already links (#286)."""
    got = _pure("""
        const [places, hasParty, hasRole] = config.properties;
        return [TP.relationshipReuse(hasParty, 'Customer', 'Order'),
                TP.relationshipReuse(places, 'Customer', 'Order'),
                TP.relationshipReuse(places, 'Person', 'Order'),
                TP.relationshipReuse(places, 'Customer', 'Person'),
                TP.relationshipReuse(hasRole, 'Person', 'Order'),
                TP.relationshipReuse(hasRole, 'Customer', 'Order')];
    """)
    assert got == ["bind", "exists", "add", "add", "bind", "add"]


# ---------------------------------------------------------------------------
# Integration: a minimal fake DOM drives the real modal / dialog code
# ---------------------------------------------------------------------------

_FAKE_DOM = """
const fs = require('fs');
global.window = global;
const els = {};
const ready = [];
class El {
    constructor(id) {
        this.id = id; this.value = ''; this.innerHTML = ''; this.textContent = '';
        this.disabled = false; this.readOnly = false; this.checked = false;
        this.dataset = {}; this.handlers = {}; this.attrs = {}; this.cls = new Set();
        const cls = this.cls;
        this.classList = {
            add: (...c) => c.forEach(x => cls.add(x)),
            remove: (...c) => c.forEach(x => cls.delete(x)),
            toggle: (c, force) => { const on = force === undefined ? !cls.has(c) : !!force;
                                    if (on) cls.add(c); else cls.delete(c); return on; },
            contains: c => cls.has(c),
        };
        this.parentElement = { classList: { add() {} } };
    }
    addEventListener(type, fn) { (this.handlers[type] = this.handlers[type] || []).push(fn); }
    fire(type, extra) {
        const ev = Object.assign({ preventDefault() {}, stopPropagation() {}, target: this }, extra || {});
        (this.handlers[type] || []).forEach(fn => fn(ev));
    }
    setAttribute(k, v) { this.attrs[k] = v; }
    removeAttribute(k) { delete this.attrs[k]; }
    insertAdjacentElement(_pos, el) { els[el.id] = el; }
    querySelectorAll() { return []; }
    focus() {}
    add() {}
}
global.document = {
    addEventListener: (type, fn) => { if (type === 'DOMContentLoaded') ready.push(fn); },
    getElementById: id => els[id] || (els[id] = new El(id)),
    createElement: () => new El(''),
    querySelectorAll: () => [],
};
global.Option = function (text, value) { this.text = text; this.value = value; };
global.bootstrap = { Modal: { getOrCreateInstance: () => ({ show() {}, hide() {} }) } };
global.escapeHtml = s => String(s === null || s === undefined ? '' : s);
const notes = [];
global.showNotification = (message, type) => notes.push([message, type]);
let saves = 0;
global.saveConfigToSession = async () => { saves += 1; return true; };
global.fetch = async () => ({ ok: true, json: async () => ({ success: true, matches: [] }) });
global.OntologyState = { loaded: true, config: __CONFIG__ };
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
const option = i => ({ target: { closest: () => ({ dataset: { termOption: String(i) } }) } });
const action = name => ({ target: { closest: sel => sel === '[data-term-action]' ? { dataset: { termAction: name } } : null } });
const $ = id => document.getElementById(id);
function extract(path, name) {
    const src = fs.readFileSync(path, 'utf8').replace(/\\r\\n/g, '\\n');
    let start = src.indexOf(`function ${name}(`);
    if (src.slice(start - 6, start) === 'async ') start -= 6;
    return src.slice(start, src.indexOf('\\n}\\n', start) + 2);
}
eval(fs.readFileSync(__PAIRS__, 'utf8'));
eval(fs.readFileSync(__PICKER__, 'utf8'));
"""


def _dom(body):
    script = (
        _FAKE_DOM.replace("__PICKER__", json.dumps(str(PICKER_JS)))
        .replace("__PAIRS__", json.dumps(str(PAIRS_JS)))
        .replace("__CONFIG__", json.dumps(CONFIG))
        + "(async () => { " + body + " })()"
        + ".then(r => process.stdout.write(JSON.stringify(r)))"
        + ".catch(e => { console.error(e && e.stack || e); process.exit(1); });"
    )
    return _node(script)


@needs_node
def test_extract_reads_crlf_sources(tmp_path):
    """Windows checkouts can have CRLF files; Linux CI only ever sees LF ones."""
    source = tmp_path / "crlf.js"
    source.write_bytes(
        b"async function first() {\r\n    return 1;\r\n}\r\n\r\n"
        b"function second() {\r\n    return 2;\r\n}\r\n"
    )
    path = json.dumps(str(source))
    got = _dom(f"return ['first', 'second'].map(n => extract({path}, n));")
    assert got == [
        "async function first() {\n    return 1;\n}",
        "function second() {\n    return 2;\n}",
    ]


_ENTITY_SETUP = f"""
eval(fs.readFileSync({json.dumps(str(ENTITY_JS))}, 'utf8'));
ready.forEach(fn => fn());
window.openAddEntityModal({{ onSave: () => {{}} }});
const classes = OntologyState.config.classes;
const before = classes.length;
async function pick(query) {{
    $('entityTermSearch').value = query;
    $('entityTermSearch').fire('input');
    $('entityTermSearchMenu').fire('click', option(0));
    await wait(400);
}}
async function create() {{
    $('entityCreateConfirm').fire('click');
    await wait(50);
    return classes.length > before ? classes[classes.length - 1] : null;
}}
"""


@needs_node
def test_add_entity_creates_referenced_class_with_its_original_iri():
    got = _dom(_ENTITY_SETUP + """
        await pick('foaf:agent');
        const name = $('entityCreateName').value;
        const created = await create();
        return { name, created: { name: created.name, uri: created.uri }, saves };
    """)
    assert got == {"name": "Agent", "created": {"name": "Agent", "uri": FOAF_AGENT}, "saves": 1}


@needs_node
def test_add_entity_renaming_a_reused_term_drops_its_iri():
    got = _dom(_ENTITY_SETUP + """
        await pick('foaf:agent');
        $('entityCreateName').value = 'Actor';
        $('entityCreateName').fire('input');
        await wait(400);
        const created = await create();
        return { name: created.name, uri: created.uri || null };
    """)
    assert got == {"name": "Actor", "uri": None}


@needs_node
def test_add_entity_existing_class_is_not_duplicated():
    got = _dom(_ENTITY_SETUP + f"""
        await pick('{BASE}Customer');
        const created = await create();
        return {{ created, name: $('entityCreateName').value,
                  shown: !$('entityTermSelected').classList.contains('d-none') }};
    """)
    assert got == {"created": None, "name": "", "shown": True}


@needs_node
def test_add_entity_existing_class_can_become_the_parent():
    got = _dom(_ENTITY_SETUP + f"""
        await pick('{BASE}Customer');
        $('entityTermSelected').fire('click', action('parent'));
        $('entityCreateName').value = 'VipCustomer';
        $('entityCreateName').fire('input');
        await wait(400);
        const created = await create();
        return {{ name: created.name, parent: created.parent, uri: created.uri || null }};
    """)
    assert got == {"name": "VipCustomer", "parent": "Customer", "uri": None}


@needs_node
def test_add_entity_plain_creation_still_works():
    got = _dom(_ENTITY_SETUP + """
        $('entityCreateName').value = 'Invoice';
        $('entityCreateName').fire('input');
        await wait(400);
        const created = await create();
        return { name: created.name, uri: created.uri || null, parent: created.parent || null };
    """)
    assert got == {"name": "Invoice", "uri": None, "parent": None}


_MAP_SETUP = f"""
global.initOntologyMap = () => {{}};
eval(extract({json.dumps(str(MAP_JS))}, 'bindExistingRelationshipFromMap'));
const props = OntologyState.config.properties;
const snapshot = p => ({{ uri: p.uri, domain: p.domain, range: p.range, count: props.length, saves }});
"""


@needs_node
def test_map_dialog_reuse_binds_unbound_relationship_in_place():
    got = _dom(_MAP_SETUP + """
        await bindExistingRelationshipFromMap(props[1], { name: 'Customer' }, { name: 'Order' });
        return snapshot(props[1]);
    """)
    assert got == {"uri": f"{FIBO}hasParty", "domain": "Customer", "range": "Order",
                   "count": 4, "saves": 1}


@needs_node
def test_map_dialog_reuse_adds_a_second_pair():
    got = _dom(_MAP_SETUP + """
        const pair = [{ name: 'Person' }, { name: 'Order' }];
        await bindExistingRelationshipFromMap(props[0], ...pair);
        await bindExistingRelationshipFromMap(props[0], ...pair);
        return Object.assign(snapshot(props[0]), { usages: props[0].usages,
            warned: notes.some(n => n[1] === 'warning') });
    """)
    assert got == {"uri": f"{BASE}places", "domain": "Customer", "range": "Order",
                   "count": 4, "saves": 1, "warned": True,
                   "usages": [{"domain": "Customer", "range": "Order"},
                              {"domain": "Person", "range": "Order"}]}


_PANEL_SETUP = f"""
var sharedRelReuse = null, sharedPanelEditIndex = -1, sharedPanelOriginalName = null;
var sharedPanelOnSaveCallback = null, sharedRelExtraPairs = [], constraintSaves = 0;
global.setSharedRelDirection = value => {{ $('sharedRelDirection').value = value; }};
global.panelGetById = id => $(id);
global.refreshSharedRelDirectionLabels = () => {{}};
global.saveRelationshipConstraintsToServer = async () => {{ constraintSaves += 1; }};
global.autoGenerateOwl = async () => {{}};
global.closeSharedPanel = () => {{}};
for (const name of ['_clearSharedRelReuse', '_showSharedRelTermInfo', '_onSharedRelTermSelected',
                    '_takePendingSharedRelPair', 'saveSharedRelationship']) {{
    eval(extract({json.dumps(str(PANELS_JS))}, name));
}}
const props = OntologyState.config.properties;
const entry = name => OntologyTermPicker.buildIndex(OntologyState.config).entries.find(e => e.name === name);
$('sharedRelDirection').value = 'forward';
"""


@needs_node
def test_panel_reuse_binds_relationship_and_keeps_iri_and_provenance():
    got = _dom(_PANEL_SETUP + """
        _onSharedRelTermSelected(entry('hasParty'));
        const locked = $('sharedRelName').readOnly;
        $('sharedRelDomain').value = 'Customer';
        $('sharedRelRange').value = 'Order';
        await saveSharedRelationship();
        const p = props[1];
        return { locked, count: props.length, name: p.name, uri: p.uri, domain: p.domain,
                 range: p.range, importedFrom: p.importedFrom, saves };
    """)
    assert got == {"locked": True, "count": 4, "name": "hasParty", "uri": f"{FIBO}hasParty",
                   "domain": "Customer", "range": "Order",
                   "importedFrom": {"domain": "FIBO"}, "saves": 1}


@needs_node
def test_panel_clearing_a_reuse_empties_the_filled_fields():
    got = _dom(_PANEL_SETUP + """
        _onSharedRelTermSelected(entry('hasParty'));
        _clearSharedRelReuse();
        return { name: $('sharedRelName').value, label: $('sharedRelLabel').value,
                 locked: $('sharedRelName').readOnly, reuse: sharedRelReuse, index: sharedPanelEditIndex };
    """)
    assert got == {"name": "", "label": "", "locked": False, "reuse": None, "index": -1}


@needs_node
def test_panel_reuse_adds_a_pair_and_keeps_the_constraints():
    got = _dom(_PANEL_SETUP + """
        props[0].direction = 'reverse';
        _onSharedRelTermSelected(entry('places'));
        const blank = [$('sharedRelDomain').value, $('sharedRelRange').value];
        $('sharedRelDomain').value = 'Person';
        $('sharedRelRange').value = 'Order';
        await saveSharedRelationship();
        const p = props[0];
        return { blank, count: props.length, uri: p.uri, direction: p.direction, usages: p.usages, constraintSaves };
    """)
    assert got == {"blank": ["", ""], "count": 4, "uri": f"{BASE}places", "direction": "reverse",
                   "usages": [{"domain": "Customer", "range": "Order"},
                              {"domain": "Person", "range": "Order"}],
                   "constraintSaves": 0}


@needs_node
def test_panel_reuse_refuses_a_pair_already_linked():
    got = _dom(_PANEL_SETUP + """
        _onSharedRelTermSelected(entry('places'));
        $('sharedRelDomain').value = 'Customer';
        $('sharedRelRange').value = 'Order';
        await saveSharedRelationship();
        return { saves, warned: notes.some(n => n[1] === 'warning') };
    """)
    assert got == {"saves": 0, "warned": True}


@needs_node
def test_panel_edit_saves_listed_and_pending_pairs_and_keeps_provenance():
    got = _dom(_PANEL_SETUP + """
        const p = props[0];
        p.importedFrom = { domain: 'FIBO' };
        sharedPanelEditIndex = 0; sharedPanelOriginalName = p.name;
        $('sharedRelName').value = p.name;
        $('sharedRelDomain').value = p.domain; $('sharedRelRange').value = p.range;
        sharedRelExtraPairs = [{ domain: 'Person', range: 'Order' }];
        $('sharedRelPairDomain').value = 'Person'; $('sharedRelPairRange').value = 'Customer';
        await saveSharedRelationship();
        const many = props[0].usages.length;
        sharedRelExtraPairs = [];
        $('sharedRelPairDomain').value = ''; $('sharedRelPairRange').value = '';
        await saveSharedRelationship();
        return { many, left: 'usages' in props[0], from: props[0].importedFrom };
    """)
    assert got == {"many": 3, "left": False, "from": {"domain": "FIBO"}}


# ---------------------------------------------------------------------------
# Source contracts (run without node)
# ---------------------------------------------------------------------------


def test_picker_script_and_css_are_loaded_before_their_users():
    page = ONTOLOGY_HTML.read_text(encoding="utf-8")
    assert "ontology/css/ontology-term-picker.css" in page
    picker = page.index("ontology/js/ontology-term-picker.js")
    assert picker < page.index("ontology/js/ontology-entity-import.js")
    assert picker < page.index("ontology/js/ontology-shared-panels.js")


def test_add_entity_modal_has_the_term_picker():
    modal = MODAL_HTML.read_text(encoding="utf-8")
    for needle in ('id="entityTermSearch"', 'id="entityTermSelected"', 'id="entityCreateParent"'):
        assert needle in modal
    assert 'style="' not in modal
    js = ENTITY_JS.read_text(encoding="utf-8")
    assert "OntologyTermPicker.attach($('entityTermSearch'), { kinds: ['class']" in js


def test_relationship_flows_use_the_term_picker():
    map_js = MAP_JS.read_text(encoding="utf-8")
    assert 'id="mapRelationshipTerm"' in map_js
    assert "kinds: ['relationship']" in map_js
    panels = PANELS_JS.read_text(encoding="utf-8")
    assert 'id="sharedRelTerm"' in panels
    assert "kinds: ['relationship']" in panels


def test_relationship_reuse_never_creates_a_second_property():
    """#286 guard: reusing a relationship binds it in place, it never pushes a copy."""
    src = MAP_JS.read_text(encoding="utf-8")
    start = src.index("async function bindExistingRelationshipFromMap(")
    body = src[start:src.index("\n}\n", start)]
    assert ".push(" not in body
    assert "relationshipReuse(" in body
