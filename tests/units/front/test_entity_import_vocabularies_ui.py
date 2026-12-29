"""Studio Add Entity → Reuse existing: standard vocabularies (#287).

Pure helpers and a fake-DOM run of the modal executed with node, plus source contracts.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
JS = REPO_ROOT / "src/front/static/ontology/js/ontology-entity-import.js"
MODAL_HTML = REPO_ROOT / "src/front/templates/partials/ontology/_ontology_entity_import_modal.html"

needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="node required")

SOURCES = [
    {
        "id": "skos",
        "label": "SKOS",
        "title": "Simple Knowledge Organization System",
        "version": "2009-08-18",
        "license": "W3C Document License (2023)",
        "source_url": "https://example.org/official.ttl",
        "license_url": "https://example.org/license",
        "available": True,
        "verified": True,
        "description": "d",
    },
    {
        "id": "dcterms",
        "label": "DCTERMS",
        "title": "DCMI Metadata Terms",
        "version": "2020-01-20",
        "license": "CC BY 4.0",
        "source_url": "https://example.org/official.ttl",
        "license_url": "https://example.org/license",
        "available": True,
        "verified": True,
        "description": "d",
    },
    {
        "id": "provo",
        "label": "PROV-O",
        "title": "The PROV Ontology",
        "version": "2013-04-30",
        "license": "W3C Document License (2023)",
        "source_url": "https://example.org/official.ttl",
        "license_url": "https://example.org/license",
        "available": True,
        "verified": True,
        "description": "d",
    },
]
DCT = "http://purl.org/dc/terms/"
CATALOG = {
    "entities": [
        {
            "name": "Agent",
            "label": "Agent",
            "uri": f"{DCT}Agent",
            "curie": "dcterms:Agent",
            "description": "A resource that acts or has the power to act.",
            "parent": "",
            "attributes": 0,
            "exists": False,
        },
    ],
    "relationships": [],
    "properties": [
        {
            "name": "creator",
            "uri": f"{DCT}creator",
            "curie": "dcterms:creator",
            "label": "Creator",
            "comment": "An entity responsible for making the resource.",
            "kind": "object",
            "importable": True,
            "range": "",
            "range_includes": [f"{DCT}Agent"],
            "exists": False,
            "name_taken": False,
        },
        {
            "name": "title",
            "uri": f"{DCT}title",
            "curie": "dcterms:title",
            "label": "Title",
            "comment": "c",
            "kind": "datatype",
            "importable": False,
            "range": "",
            "range_includes": [],
            "exists": False,
            "name_taken": False,
        },
        {
            "name": "relation",
            "uri": f"{DCT}relation",
            "curie": "dcterms:relation",
            "label": "Relation",
            "comment": "c",
            "kind": "unspecified",
            "importable": False,
            "range": "",
            "range_includes": [],
            "exists": False,
            "name_taken": False,
        },
    ],
    "prefixes": {"dcterms": DCT},
}

_PURE = """
const fs = require('fs');
global.window = {};
global.document = { addEventListener: () => {}, getElementById: () => null };
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const EI = window.EntityImport;
const catalog = __CATALOG__;
process.stdout.write(JSON.stringify((() => { __BODY__ })()));
"""

# Minimal DOM: elements by id, optgroups/options, delegated listeners, fetch stub.
_DOM = r"""
const fs = require('fs');
class ClassList {
  constructor() { this.set = new Set(); }
  add(...c) { c.forEach(x => this.set.add(x)); }
  remove(...c) { c.forEach(x => this.set.delete(x)); }
  toggle(c, on) { const v = on === undefined ? !this.set.has(c) : on; v ? this.set.add(c) : this.set.delete(c); return v; }
  contains(c) { return this.set.has(c); }
}
class El {
  constructor(id, tag) { this.id = id; this.tagName = tag || 'div'; this.classList = new ClassList();
    this.listeners = {}; this.children = []; this.value = ''; this.disabled = false; this.dataset = {};
    this._html = ''; this.label = ''; this.title = ''; }
  set innerHTML(v) { this._html = v; this.children = []; }
  get innerHTML() { return this._html; }
  get options() { const out = []; const walk = n => n.children.forEach(c => { if (c.tagName === 'option') out.push(c); else walk(c); }); walk(this); return out; }
  add(o) { this.children.push(o); }
  appendChild(c) { this.children.push(c); return c; }
  addEventListener(t, f) { (this.listeners[t] = this.listeners[t] || []).push(f); }
  fire(t, e) { (this.listeners[t] || []).forEach(f => f(Object.assign({ target: this }, e || {}))); }
  focus() {}
  set textContent(v) { this._html = String(v); }
  get textContent() { return this._html; }
}
global.Option = class extends El { constructor(text, value) { super('', 'option'); this.text = text; this.value = value; } };
const els = {};
const tabs = [];
global.document = {
  listeners: {},
  getElementById: id => els[id] || (els[id] = new El(id)),
  createElement: tag => new El('', tag),
  querySelectorAll: sel => sel === '[data-add-tab]' ? tabs : [],
  addEventListener: (t, f) => { (document.listeners[t] = document.listeners[t] || []).push(f); },
};
['create', 'reuse'].forEach(t => { const b = new El('tab-' + t, 'button'); b.dataset.addTab = t; tabs.push(b); });
global.window = {};
global.escapeHtml = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const notes = [];
global.showNotification = (m, t) => notes.push([m, t]);
global.bootstrap = { Modal: { getOrCreateInstance: () => ({ show() {}, hide() {} }) } };
global.loadOntologyFromSession = async () => {};
global.initOntologyMap = () => {};
global.OntologyState = { config: { classes: [], properties: [] } };
const calls = [];
const REGISTRY = __REGISTRY__;
const LOAD_FAILS = __LOAD_FAILS__;
global.fetch = async (url, opts) => {
  const raw = opts && opts.body;
  calls.push({ url, body: raw instanceof FormData ? { file: raw.get('file').name } : (raw ? JSON.parse(raw) : null) });
  let body;
  if (url === '/ontology/entity-import/sources') body = { success: true, sources: __SOURCES__ };
  else if (url === '/ontology/bridges/domains') body = REGISTRY;
  else if (/\/(upload|fetch)$/.test(url)) body = LOAD_FAILS ? { success: false, message: 'offline' }
    : { success: true, source: Object.assign({}, __SOURCES__[1], { available: true }) };
  else if (url.startsWith('/ontology/entity-import/vocabularies/')) body = Object.assign({ success: true }, __CATALOG__);
  else if (url.includes('/versions')) body = { success: true, versions: ['3', '2'] };
  else if (url.startsWith('/ontology/entity-import/domains/')) body = { success: true, entities: [], relationships: [] };
  else if (url === '/ontology/entity-import') body = { success: true, imported: ['Agent'], linked: [], uri_renames: {},
    skipped: [], relationships: ['creator'], skipped_relationships: [] };
  else body = { success: false, message: 'unexpected ' + url };
  const ok = body.success !== false;
  return { ok, status: ok ? 200 : 500, json: async () => body };
};
eval(fs.readFileSync(__SOURCE__, 'utf8'));
document.listeners.DOMContentLoaded.forEach(f => f());
const tick = () => new Promise(r => setTimeout(r, 0));
const $ = id => document.getElementById(id);
(async () => {
  window.openAddEntityModal();
  tabs[1].listeners.click.forEach(f => f());
  await tick(); await tick();
  const result = await (async () => { __BODY__ })();
  process.stdout.write(JSON.stringify(result));
})().catch(e => { console.error(e.stack); process.exit(1); });
"""


def _run(template, body, registry=None, sources=SOURCES, load_fails=False):
    script = (
        template.replace("__SOURCE__", json.dumps(str(JS)))
        .replace("__CATALOG__", json.dumps(CATALOG))
        .replace("__SOURCES__", json.dumps(sources))
        .replace("__LOAD_FAILS__", json.dumps(load_fails))
        .replace(
            "__REGISTRY__", json.dumps(registry or {"success": True, "domains": [{"name": "CRM"}]})
        )
        .replace("__BODY__", body)
    )
    done = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


@needs_node
def test_parse_source_distinguishes_vocabularies_from_contexts():
    got = _run(
        _PURE, "return [EI.parseSource('vocab:skos'), EI.parseSource('CRM'), EI.parseSource('')];"
    )
    assert got == [{"kind": "vocabulary", "id": "skos"}, {"kind": "context", "name": "CRM"}, None]


@needs_node
def test_only_object_properties_are_offered_as_relationships():
    assert _run(_PURE, "return EI.importableProperties(catalog).map(p => p.name);") == ["creator"]


@needs_node
def test_source_select_groups_standard_vocabularies_and_registry_contexts():
    got = _run(
        _DOM,
        """
      const groups = $('entityImportDomain').children.filter(c => c.tagName === 'optgroup');
      return groups.map(g => [g.label, g.children.map(o => [o.value, o.text])]);
    """,
    )
    assert got == [
        [
            "Standard vocabularies",
            [
                ["vocab:skos", "SKOS · Simple Knowledge Organization System"],
                ["vocab:dcterms", "DCTERMS · DCMI Metadata Terms"],
                ["vocab:provo", "PROV-O · The PROV Ontology"],
            ],
        ],
        ["Registry contexts", [["CRM", "CRM"]]],
    ]


@needs_node
def test_vocabularies_are_listed_when_the_registry_is_unavailable():
    got = _run(
        _DOM,
        """
      const groups = $('entityImportDomain').children.filter(c => c.tagName === 'optgroup');
      return [groups.map(g => g.label), $('entityImportError').textContent];
    """,
        registry={"success": False, "message": "Registry unavailable"},
    )
    assert got == [["Standard vocabularies"], "Registry unavailable"]


@needs_node
def test_picking_a_vocabulary_needs_no_version_and_shows_the_read_only_notice():
    got = _run(
        _DOM,
        """
      const select = $('entityImportDomain');
      select.value = 'vocab:dcterms';
      select.fire('change');
      await tick(); await tick();
      const version = $('entityImportVersion');
      return {
        urls: calls.map(c => c.url),
        version: [version.disabled, version.options.map(o => o.text)],
        notice: $('entityImportVocabNotice').classList.contains('d-none') ? '' : $('entityImportVocabNotice').innerHTML,
        list: $('entityImportList').innerHTML,
        props: $('entityImportProps').innerHTML,
        note: $('entityImportPropsNote').textContent,
      };
    """,
    )
    assert "/ontology/entity-import/vocabularies/dcterms/catalog" in got["urls"]
    assert not any("/entity-import/domains/" in u for u in got["urls"])
    assert got["version"] == [True, ["2020-01-20"]]
    assert "Official file" in got["notice"] and "never modified" in got["notice"]
    assert "dcterms:Agent" in got["list"] and "A resource that acts" in got["list"]
    assert 'data-vocab-prop="creator"' in got["props"] and "Creator" in got["props"]
    assert (
        'data-vocab-prop="title"' not in got["props"]
        and 'data-vocab-prop="relation"' not in got["props"]
    )
    assert got["note"] == "2 datatype or untyped properties are not offered as relationships."


@needs_node
def test_vocabulary_terms_offer_copy_only_and_post_the_vocabulary_payload():
    got = _run(
        _DOM,
        """
      const select = $('entityImportDomain');
      select.value = 'vocab:dcterms';
      select.fire('change');
      await tick(); await tick();
      const modal = $('entityImportModal');
      modal.listeners.change.forEach(f => f({ target: { dataset: { entity: 'Agent' }, checked: true } }));
      modal.listeners.change.forEach(f => f({ target: { dataset: { vocabProp: 'creator' }, checked: true } }));
      const row = $('entityImportList').innerHTML;
      const summary = $('entityImportSummary').textContent;
      const disabled = $('entityImportConfirm').disabled;
      $('entityImportConfirm').fire('click');
      await tick(); await tick(); await tick();
      return { row, summary, disabled, post: calls.find(c => c.url === '/ontology/entity-import').body, notes };
    """,
    )
    assert 'data-mode="virtual"' not in got["row"] and 'data-mode="rename"' not in got["row"]
    assert "Copied with its original IRI" in got["row"] and f"{DCT}Agent" in got["row"]
    assert got["summary"] == "1 entity and 1 relationship will be copied"
    assert got["disabled"] is False
    assert got["post"] == {
        "vocabulary": "dcterms",
        "entities": ["Agent"],
        "properties": ["creator"],
    }
    assert got["notes"][0][1] == "success"


NOT_LOADED = [{**s, "available": False, "verified": False} for s in SOURCES]
_PICK_DCTERMS = """
      const select = $('entityImportDomain');
      select.value = 'vocab:dcterms';
      select.fire('change');
      await tick(); await tick();
      const hidden = id => $(id).classList.contains('d-none');
      const catalogCalls = () => calls.filter(c => c.url.endsWith('/catalog')).length;
"""


@needs_node
def test_a_vocabulary_that_is_not_loaded_asks_for_its_file():
    got = _run(
        _DOM,
        _PICK_DCTERMS + """
      return { load: hidden('entityImportVocabLoad'), body: hidden('entityImportBody'),
        catalogs: catalogCalls(), notice: $('entityImportVocabNotice').innerHTML };
    """,
        sources=NOT_LOADED,
    )
    assert (got["load"], got["body"], got["catalogs"]) == (False, True, 0)
    assert "Not loaded" in got["notice"] and "https://example.org/official.ttl" in got["notice"]


@needs_node
@pytest.mark.parametrize(
    "act,call",
    [
        (
            "$('entityImportVocabFile').fire('change', "
            "{ target: { files: [new Blob(['x'])], value: 'dc.ttl' } });",
            {
                "url": "/ontology/entity-import/vocabularies/dcterms/upload",
                "body": {"file": "blob"},
            },
        ),
        (
            "$('entityImportVocabFetch').fire('click');",
            {"url": "/ontology/entity-import/vocabularies/dcterms/fetch", "body": None},
        ),
    ],
)
def test_loading_the_file_then_shows_its_terms(act, call):
    got = _run(
        _DOM,
        _PICK_DCTERMS + act + """
      await tick(); await tick(); await tick();
      return { calls, body: hidden('entityImportBody'), list: $('entityImportList').innerHTML,
        disabled: $('entityImportVocabFetch').disabled };
    """,
        sources=NOT_LOADED,
    )
    assert call in got["calls"]
    assert got["body"] is False and "dcterms:Agent" in got["list"]
    assert got["disabled"] is False


@needs_node
def test_a_failed_fetch_shows_the_error_and_keeps_the_upload_available():
    got = _run(
        _DOM,
        _PICK_DCTERMS + """
      $('entityImportVocabFetch').fire('click');
      await tick(); await tick(); await tick();
      return [$('entityImportError').textContent, hidden('entityImportVocabLoad'), catalogCalls()];
    """,
        sources=NOT_LOADED,
        load_fails=True,
    )
    assert got == ["offline", False, 0]


@needs_node
def test_registry_contexts_still_use_versions_and_copy_or_link():
    got = _run(
        _DOM,
        """
      const select = $('entityImportDomain');
      select.value = 'CRM';
      select.fire('change');
      await tick(); await tick();
      return { urls: calls.map(c => c.url), notice: $('entityImportVocabNotice').classList.contains('d-none') };
    """,
    )
    assert "/ontology/entity-import/domains/CRM/versions" in got["urls"]
    assert any(
        u.startswith("/ontology/entity-import/domains/CRM/catalog?version=3") for u in got["urls"]
    )
    assert got["notice"] is True


def test_modal_has_the_vocabulary_notice_and_relationship_list():
    modal = MODAL_HTML.read_text(encoding="utf-8")
    for needle in (
        'id="entityImportVocabNotice"',
        'id="entityImportVocabFile"',
        'id="entityImportVocabFetch"',
        'id="entityImportPropsBlock"',
        'id="entityImportProps"',
        'id="entityImportPropsNote"',
    ):
        assert needle in modal
    assert 'style="' not in modal


def test_wiring_uses_the_vocabulary_routes():
    js = JS.read_text(encoding="utf-8")
    assert "'/ontology/entity-import/sources'" in js
    assert "/ontology/entity-import/vocabularies/${encodeURIComponent(id)}/catalog" in js
    assert "vocabulary: state.vocabulary.id," in js
    assert "optgroup('Standard vocabularies'" in js


def test_xsd_is_never_offered_as_a_vocabulary_source():
    js = JS.read_text(encoding="utf-8")
    assert "xsd" not in js.lower()
