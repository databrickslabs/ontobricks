"""Code lists in the Studio: the attribute picker and the "Code lists" section (#364).

The real scripts run under node with a stubbed DOM, as in test_enumeration_ui.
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
    dataset: {}, style: {}, innerHTML: '', textContent: '', value: '', hidden: false, disabled: false,
    files: [],
    classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    addEventListener() {}, setAttribute() {}, getAttribute: () => null, appendChild() {}, remove() {},
    querySelector: () => null, querySelectorAll: () => [], closest: () => null,
});
global.document = {
    readyState: 'complete', documentElement: { dataset: {} }, body: makeEl(),
    getElementById: id => (elements[id] = elements[id] || makeEl()),
    createElement: () => makeEl(),
    querySelector: () => null, querySelectorAll: () => [], dispatchEvent() {}, addEventListener() {},
};
const load = p => vm.runInThisContext(fs.readFileSync(p, 'utf8'), { filename: p });
const run = code => vm.runInThisContext(code);
"""

_SCRIPTS = [
    "global/js/utils.js",
    "ontology/js/ontology-enum-values.js",
    "ontology/js/ontology-code-lists.js",
    "ontology/js/ontology-shared-panels.js",
]

LIST_URI = "http://t/CodeList/order-status"
LISTS = [
    {
        "uri": LIST_URI,
        "label": "Order status",
        "description": "",
        "concepts": [
            {"uri": LIST_URI + "/open", "label": "Open", "notation": "OPEN"},
            {"uri": LIST_URI + "/closed", "label": "Closed", "notation": "CLOSED"},
            {"uri": LIST_URI + "/dup", "label": "", "notation": "CLOSED"},
        ],
        "used_by": ["Order.status"],
    },
    {
        "uri": "http://t/CodeList/colour",
        "label": "Colour",
        "description": "",
        "concepts": [{"uri": "http://t/CodeList/colour/red", "label": "Red", "notation": "RED"}],
        "used_by": [],
    },
]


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


_FAKE_FETCH = """
global.calls = [];
global.replies = { list: { success: true, code_lists: %(lists)s }, save: { success: true, message: 'saved' } };
global.fetch = async (url, opts = {}) => {
    const body = opts.body ? JSON.parse(opts.body) : null;
    calls.push({ url, method: opts.method || 'GET', body });
    const key = url.includes('/list') ? 'list' : url.includes('/save') ? 'save' : 'other';
    const reply = (replies[key] || { success: true });
    const status = reply.__status || 200;
    const { __status, ...data } = reply;
    return { ok: status < 400, status, json: async () => data };
};
"""


def _studio(body, *, lists=LISTS, classes=None, view_only=False):
    """Load the scripts with *lists* cached, open entity 0, run *body*."""
    if classes is None:
        classes = [{
            "name": "Order",
            "dataProperties": [{
                "name": "status", "localName": "status", "range": "string",
                "codeListUri": LIST_URI, "codeListValueField": "notation",
            }],
        }]
    return _run(
        _SCRIPTS,
        f"""
        const notes = [];
        global.showNotification = (text, kind) => notes.push({{ text, kind }});
        global.saveConfigToSession = () => {{}};
        global.OB = {{ canEditOntology: () => {str(not view_only).lower()} }};
        global.bootstrap = {{ Modal: {{ getOrCreateInstance: () => ({{ show() {{}}, hide() {{}} }}) }} }};
        global.OntologyState = {{ config: {{ classes: {json.dumps(classes)}, properties: [] }} }};
        {_FAKE_FETCH % {"lists": json.dumps(lists)}}
        CodeLists._cache = {json.dumps(lists)};
        CodeLists.loaded = true;
        run(`sharedPanelElement = null; sharedPanelEditType = 'entity'; sharedPanelEditIndex = 0;
             sharedPanelViewOnly = {str(view_only).lower()};
             sharedPanelOwnAttributes = OntologyState.config.classes[0].dataProperties
                 .map(p => EnumValues.toPanel(p));
             sharedPanelInheritedAttributes = [];`);
        const stored = () => OntologyState.config.classes[0].dataProperties;
        const html = () => elements.sharedEntityAttributes.innerHTML;
        {body}
        """,
    )


class TestLookup:
    def test_values_read_notation_or_label_once_and_skip_blanks(self):
        out = _run(
            _SCRIPTS,
            f"""const list = {json.dumps(LISTS[0])};
            emit({{
                notation: CodeLists.values(list, 'notation'),
                label: CodeLists.values(list, 'label'),
                missing: CodeLists.values(undefined, 'label'),
            }});""",
        )
        assert out == {"notation": ["OPEN", "CLOSED"], "label": ["Open", "Closed"], "missing": []}

    def test_ensure_loaded_fetches_once_for_concurrent_callers(self):
        out = _run(
            _SCRIPTS,
            f"""{_FAKE_FETCH % {"lists": json.dumps(LISTS)}}
            await Promise.all([CodeLists.ensureLoaded(), CodeLists.ensureLoaded()]);
            emit({{
                calls: calls.filter(c => c.url.includes('/list')).length,
                names: CodeLists.cached().map(l => l.label),
                find: CodeLists.find('{LIST_URI}').label,
            }});""",
        )
        assert out == {"calls": 1, "names": ["Order status", "Colour"], "find": "Order status"}

    def test_a_failed_load_is_reported_and_retried_later(self):
        out = _run(
            _SCRIPTS,
            """global.fetch = async () => ({ ok: false, status: 500, json: async () => ({ message: 'boom' }) });
            let message = null;
            try { await CodeLists.ensureLoaded(); } catch (e) { message = e.message; }
            emit({ message, loaded: CodeLists.loaded });""",
        )
        assert out == {"message": "boom", "loaded": False}


class TestRefs:
    def test_refs_keep_only_the_code_list_pair(self):
        out = _run(
            _SCRIPTS,
            """emit([
                EnumValues.refs({ codeListUri: 'u', codeListValueField: 'label', enumValues: [{ value: 'a' }] }),
                EnumValues.refs({ codeListUri: 'u' }),
                EnumValues.refs({ enumValues: [{ value: 'a' }] }),
            ]);""",
        )
        assert out == [
            {"codeListUri": "u", "codeListValueField": "label"},
            {"codeListUri": "u", "codeListValueField": "notation"},
            {},
        ]

    def test_carried_drops_inline_values_when_a_list_is_set(self):
        out = _run(
            _SCRIPTS,
            """emit([
                EnumValues.carried({ codeListUri: 'u', codeListValueField: 'notation', enumValues: [{ value: 'a' }] }),
                EnumValues.carried({ enumValues: [{ value: 'a' }] }),
            ]);""",
        )
        assert out == [
            {"codeListUri": "u", "codeListValueField": "notation"},
            {"enumValues": [{"value": "a"}]},
        ]

    def test_stored_keeps_the_reference_and_no_inline_values(self):
        out = _run(
            _SCRIPTS,
            """emit(EnumValues.toStored({
                name: 'status', codeListUri: 'u', codeListValueField: 'label',
                enumValues: [{ value: 'stale' }], enumOpen: true,
            }));""",
        )
        assert out == {"name": "status", "localName": "status", "codeListUri": "u", "codeListValueField": "label"}


class TestPicker:
    def test_a_code_list_attribute_shows_its_source_and_values(self):
        out = _studio(
            """const attr = sharedPanelOwnAttributes[0];
            attr.enumOpen = true;
            renderSharedEntityAttributes(false);
            emit({ html: html() });"""
        )
        markup = out["html"]
        assert "Code list</button>" in markup
        assert 'aria-pressed="true" onclick="setSharedAttributeSource(0, \'codelist\')"' in markup
        assert "Order status" in markup
        assert "<code>OPEN</code>" in markup and "<code>CLOSED</code>" in markup
        assert "setSharedAttributeCodeListField(0, this.value)" in markup

    def test_opening_a_code_list_attribute_does_not_create_inline_values(self):
        out = _studio(
            """toggleSharedAttributeValues('own', 0);
            toggleSharedAttributeValues('own', 0);
            toggleSharedAttributeValues('own', 0);
            emit(sharedPanelOwnAttributes[0]);"""
        )
        assert "enumValues" not in out
        assert out["codeListUri"] == LIST_URI
        assert out["enumOpen"] is True

    def test_switching_to_own_values_drops_the_list(self):
        out = _studio(
            """await setSharedAttributeSource(0, 'inline');
            emit({ stored: stored()[0], attr: sharedPanelOwnAttributes[0] });"""
        )
        assert "codeListUri" not in out["stored"]
        assert "codeListValueField" not in out["stored"]
        assert "codeListUri" not in out["attr"]

    def test_switching_to_a_code_list_drops_the_inline_values(self):
        out = _studio(
            """const plain = [{ name: 'status', range: 'string', enumValues: [{ value: 'x' }] }];
            OntologyState.config.classes[0].dataProperties = plain;
            sharedPanelOwnAttributes = plain.map(p => EnumValues.toPanel(p));
            await setSharedAttributeSource(0, 'codelist');
            emit(stored()[0]);""",
            classes=[{"name": "Order", "dataProperties": []}],
        )
        assert out["codeListUri"] == LIST_URI
        assert out["codeListValueField"] == "notation"
        assert "enumValues" not in out

    def test_switching_without_any_list_is_refused_with_a_hint(self):
        out = _studio(
            """await setSharedAttributeSource(0, 'codelist');
            emit({ stored: stored()[0], notes });""",
            classes=[{"name": "Order", "dataProperties": [
                {"name": "status", "range": "string", "enumValues": [{"value": "x"}]},
            ]}],
            lists=[],
        )
        assert out["stored"]["enumValues"] == [{"value": "x"}]
        assert "codeListUri" not in out["stored"]
        assert "Code list" in out["notes"][0]["text"]
        assert out["notes"][0]["kind"] == "warning"

    def test_the_value_field_and_the_list_can_be_changed(self):
        out = _studio(
            f"""setSharedAttributeCodeListField(0, 'label');
            setSharedAttributeCodeList(0, 'http://t/CodeList/colour');
            setSharedAttributeCodeList(0, 'http://t/CodeList/unknown');
            emit(stored()[0]);"""
        )
        assert out["codeListValueField"] == "label"
        assert out["codeListUri"] == "http://t/CodeList/colour"

    def test_an_unrelated_edit_keeps_the_reference(self):
        out = _studio("addSharedEntityAttribute(); emit(stored()[0]);")
        assert out["codeListUri"] == LIST_URI
        assert out["codeListValueField"] == "notation"

    def test_a_read_only_user_cannot_switch_the_source(self):
        out = _studio(
            "await setSharedAttributeSource(0, 'inline'); emit(stored()[0]);",
            view_only=True,
        )
        assert out["codeListUri"] == LIST_URI

    def test_an_inherited_code_list_attribute_keeps_its_reference(self):
        classes = [
            {"name": "Base", "dataProperties": [{
                "name": "status", "range": "string", "codeListUri": LIST_URI, "codeListValueField": "label",
            }]},
            {"name": "Order", "parent": "Base", "dataProperties": []},
        ]
        out = _studio("emit(getSharedInheritedProperties('Base'));", classes=classes)
        assert out[0]["codeListUri"] == LIST_URI
        assert out[0]["codeListValueField"] == "label"
        assert out[0]["inheritedFrom"] == "Base"

    def test_a_missing_list_is_flagged_not_hidden(self):
        out = _studio(
            """sharedPanelOwnAttributes[0].enumOpen = true;
            renderSharedEntityAttributes(false);
            emit(html());""",
            lists=[LISTS[1]],
        )
        assert "Missing list" in out
        assert "not defined in this context" in out


class TestSection:
    def test_rows_show_usage_and_block_deleting_a_used_list(self):
        out = _run(
            _SCRIPTS,
            f"""CodeLists._cache = {json.dumps(LISTS)}; CodeLists.loaded = true;
            global.OB = {{ canEditOntology: () => true }};
            CodeListsModule.renderRows();
            emit(elements.codeListRows.innerHTML);""",
        )
        assert "Order status" in out and "<code>Order.status</code>" in out
        assert 'data-action="delete" data-uri="http://t/CodeList/order-status"' in out
        used = out.split('data-action="delete"')[1].split(">")[0]
        free = out.split('data-action="delete"')[2].split(">")[0]
        assert "disabled" in used
        assert "disabled" not in free

    def test_write_controls_are_disabled_for_read_only_users(self):
        out = _run(
            _SCRIPTS,
            f"""CodeLists._cache = {json.dumps(LISTS)}; CodeLists.loaded = true;
            global.OB = {{ canEditOntology: () => false }};
            CodeListsModule.applyWriteGate();
            emit({{ rows: elements.codeListRows.innerHTML, newBtn: elements.codeListNewBtn.disabled }});""",
        )
        assert out["newBtn"] is True
        assert out["rows"].count("disabled") >= 4  # edit and delete on each row

    def test_a_list_needs_a_name_before_it_is_saved(self):
        out = _studio(
            """CodeListsModule.openNew();
            elements.codeListLabel.value = '  ';
            CodeListsModule.draft.label = '  ';
            await CodeListsModule.save();
            emit({ error: elements.codeListError.textContent, posts: calls.filter(c => c.method === 'POST').length });"""
        )
        assert "needs a name" in out["error"]
        assert out["posts"] == 0

    def test_a_new_list_is_saved_without_a_uri(self):
        out = _studio(
            """CodeListsModule.openNew();
            CodeListsModule.draft.label = 'Priority';
            CodeListsModule.draft.concepts.push({ label: 'High', notation: 'H', definition: '' });
            await CodeListsModule.save();
            emit(calls.filter(c => c.method === 'POST')[0].body);"""
        )
        code_list = out["code_list"]
        assert "uri" not in code_list
        assert out["create"] is True
        assert code_list["label"] == "Priority"
        assert code_list["concepts"] == [{"label": "High", "notation": "H", "definition": ""}]

    def test_a_new_list_defaults_uri_from_global_base_and_allows_override(self):
        out = _studio(
            """CodeListsModule._defaultBaseUri = 'https://global.example.org';
            CodeListsModule.openNew();
            CodeListsModule.draft.label = 'Contract Status';
            CodeListsModule._syncAutoUri();
            const autoUri = elements.codeListUri.value;
            const editableOnNew = !elements.codeListUri.readOnly;
            CodeListsModule._uriCustomized = true;
            CodeListsModule.draft.uri = 'https://custom.example.org/ContractStatus';
            await CodeListsModule.save();
            CodeListsModule.openEdit('%s');
            const readonlyOnEdit = !!elements.codeListUri.readOnly;
            emit({ autoUri, editableOnNew, readonlyOnEdit, post: calls.filter(c => c.method === 'POST')[0].body });""" % LIST_URI
        )
        assert out["autoUri"] == "https://global.example.org#CodeList/Contract_Status"
        assert out["editableOnNew"] is True
        assert out["readonlyOnEdit"] is True
        assert out["post"]["create"] is True
        assert out["post"]["code_list"]["uri"] == "https://custom.example.org/ContractStatus"

    def test_an_existing_list_keeps_its_uri_and_concept_fields(self):
        out = _studio(
            """const entry = CodeLists.find('%s');
            entry.concepts[0].broader = ['http://t/parent'];
            CodeLists._cache = [entry];
            CodeListsModule.openEdit('%s');
            CodeListsModule.draft.label = 'Status v2';
            await CodeListsModule.save();
            emit(calls.filter(c => c.method === 'POST')[0].body.code_list);""" % (LIST_URI, LIST_URI)
        )
        assert out["uri"] == LIST_URI
        assert out["label"] == "Status v2"
        assert out["concepts"][0]["broader"] == ["http://t/parent"]

    def test_a_server_refusal_is_shown_in_the_modal(self):
        out = _studio(
            """CodeListsModule.openNew();
            CodeListsModule.draft.label = 'Priority';
            replies.save = { success: false, message: 'Duplicate code list URI', __status: 409 };
            await CodeListsModule.save();
            emit(elements.codeListError.textContent);""",
        )
        assert out == "Duplicate code list URI"

    def test_a_refused_delete_shows_the_server_message(self):
        out = _studio(
            """let dialogOpts = null;
            global.showConfirmDialog = async opts => { dialogOpts = opts; return true; };
            replies.other = { success: false, message: 'Code list is used by Order.status', __status: 409 };
            await CodeListsModule.remove('%s');
            emit({ dialog: dialogOpts, notes });""" % LIST_URI
        )
        assert out["dialog"]["title"] == "Delete code list"
        assert out["dialog"]["confirmClass"] == "btn-danger"
        assert out["notes"][-1] == {"text": "Code list is used by Order.status", "kind": "error"}

    def test_cancelling_the_delete_dialog_does_not_post(self):
        out = _studio(
            """global.showConfirmDialog = async () => false;
            await CodeListsModule.remove('%s');
            emit(calls.filter(c => c.method === 'POST').length);""" % LIST_URI
        )
        assert out == 0

    @pytest.mark.parametrize(
        ("name", "expected"),
        [("a.ttl", "turtle"), ("b.rdf", "xml"), ("c.xml", "xml"), ("d.jsonld", "json-ld"),
         ("e.nt", "nt"), ("f.n3", "n3"), ("g.txt", "turtle")],
    )
    def test_the_import_format_follows_the_file_extension(self, name, expected):
        out = _run(
            _SCRIPTS + ["semantic/js/semantic-import.js"],
            f"emit(SkosImportPage.formatFor({json.dumps(name)}));",
        )
        assert out == expected
