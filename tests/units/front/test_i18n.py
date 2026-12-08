"""Contracts for the UI internationalisation layer (English / Korean).

The UI is authored in English. ``global/js/i18n.js`` translates server
markup and script-generated text on the client using the flat dictionary in
``global/js/i18n-ko.js``; the server decides ``<html lang>`` from the
``ob_lang`` cookie (falling back to ``ONTOBRICKS_UI_LANG``) and only ships the
dictionary to non-English pages.
"""

import json
import re
import shutil
import subprocess
from html.parser import HTMLParser
from pathlib import Path

import pytest

from front.fastapi.dependencies import (
    SUPPORTED_UI_LANGS,
    UI_LANG_COOKIE,
    default_ui_lang,
    resolve_ui_lang,
    ui_lang_choices,
    ui_lang_cookie_name,
)

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
FRONT = REPO_ROOT / "src/front"
TEMPLATES = FRONT / "templates"
STATIC = FRONT / "static"
STATIC_JS = STATIC / "global/js"
I18N_JS = STATIC_JS / "i18n.js"
KO_JS = STATIC_JS / "i18n-ko.js"
VENDOR = STATIC / "global/vendor"  # third-party bundles, not UI copy
I18N_CSS = STATIC / "global/css/i18n.css"
BASE_HTML = TEMPLATES / "base.html"
MENU_CONFIG = FRONT / "config/menu_config.json"
MINI_DOM = REPO_ROOT / "tests/fixtures/i18n_mini_dom.js"
UNTRANSLATED_BASELINE = Path(__file__).with_name("i18n_untranslated_baseline.json")

needs_node = pytest.mark.skipif(
    shutil.which("node") is None, reason="node is required to run the i18n module"
)


def _ko_dict() -> dict:
    src = KO_JS.read_text(encoding="utf-8")
    body = src[src.index("= {") + 2 : src.rindex("}") + 1]
    return json.loads(body)


def _run_node(script: str) -> object:
    completed = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    assert completed.returncode == 0, completed.stderr
    return json.loads(completed.stdout)


_CORE_HARNESS = """
const fs = require('fs');
global.window = {};
global.document = { addEventListener() {} };
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const core = window.OB_I18N_CORE;
const dict = __DICT__;
const out = __INPUTS__.map(s => {
    const hit = core.translateWith(dict, s);
    return hit === null ? null : core.keepPadding(s, hit);
});
process.stdout.write(JSON.stringify(out));
"""


def _translate(dict_: dict, inputs: list) -> list:
    return _run_node(
        _CORE_HARNESS.replace("__SOURCE__", json.dumps(str(I18N_JS)))
        .replace("__DICT__", json.dumps(dict_, ensure_ascii=False))
        .replace("__INPUTS__", json.dumps(inputs, ensure_ascii=False))
    )


# Runs the real translator over a tree built with the mini DOM. __TREE__ is a
# JS expression using h() and __TARGET__ the node handed to translateTree; the
# harness returns textContent / title per id.
_DOM_HARNESS = """
const fs = require('fs');
const dom = require(__MINI_DOM__);
global.window = {};
global.document = dom.document;
global.Node = dom.Node;
global.NodeFilter = dom.NodeFilter;
const h = dom.h;
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const translator = window.OB_I18N_CORE.createTranslator(__DICT__);
const root = __TREE__;
translator.translateTree(__TARGET__);
const ids = __IDS__;
const out = {};
for (const id of ids) {
    const el = root.getElementById(id);
    out[id] = { text: el.textContent, title: el.getAttribute('title') };
}
process.stdout.write(JSON.stringify(out));
"""

DOM_DICT = {"Save": "저장", "Edit": "편집", "Loading": "불러오는 중", "Mapping": "매핑"}


def _translate_tree(tree_js: str, ids: list, target: str = "root") -> dict:
    script = (
        _DOM_HARNESS.replace("__MINI_DOM__", json.dumps(str(MINI_DOM)))
        .replace("__SOURCE__", json.dumps(str(I18N_JS)))
        .replace("__DICT__", json.dumps(DOM_DICT, ensure_ascii=False))
        .replace("__TREE__", tree_js)
        .replace("__IDS__", json.dumps(ids))
        .replace("__TARGET__", target)
    )
    return _run_node(script)


# Product / standard names shown as-is in every language.
KEEP_IN_ENGLISH = {
    "API",
    "Databricks",
    "Genie Pages",
    "GitHub",
    "Lakebase",
    "Lakehouse",
    "Neo4j",
    "OWL",
    "OntoBricks",
    "R2RML",
    "Spark SQL",
    "UI",
    "Unity Catalog",
}

SAMPLE = {
    "Save": "저장",
    "{n} entities": "엔티티 {n}개",
    "Error deleting relationship:": "관계 삭제 오류:",
    "Loading": "불러오는 중",
}

# Containers that render user-authored content. Each must carry
# data-i18n-skip so ontology / data names are never matched against the
# dictionary.
USER_CONTENT_ROOTS = (
    # Ontology
    "classHierarchyTree",
    "propertiesList",
    "groupMembersList",
    "axiomsList",
    "expressionsList",
    "ifThenRulesList",
    "sparqlList",
    "cohortRulesList",
    "cohortLinksList",
    "cohortCompatList",
    "cohortSampleValuesList",
    "metaAttrTableList",
    "metaAttrColumnList",
    "wizardMetadataTableBody",
    "assistantMessages",
    "ontology-map-container",
    # Mapping
    "entityDetailList",
    "relationshipDetailList",
    "manualAssignmentTree",
    "diagEntitiesBody",
    "diagRelationshipsBody",
    "mapping-map-container",
    "panelBody",
    # Knowledge graph explorer and query results
    "sgContainer",
    "sgDetailsContent",
    "sgClusterList",
    "sgSeedTableBody",
    "chatMessages",
    "cohortPreviewBody",
    "inferredTriplesBody",
    "buildInferredBody",
    "pagerankDetailBody",
    "dqExecViolationsTable",
    "shaclFacetsEntity",
    "shaclFacetsSubtitle",
    "sgFindPathSourceList",
    "sgFindPathTargetList",
    # Registry
    "registryDomainsList",
    "bridgesContent",
    "exportObxTableBody",
    "importObxTableBody",
    # Domain
    "domainDiscussionsContainer",
    "docFileList",
    "docQueueList",
    "metadataTablesBody",
    "tableSelectionBody",
    "addDataAssetsList",
    "pagesSelectedList",
    "pagesSearchBody",
    "dsModalTableName",
    "unmappedEntitiesList",
    "unmappedRelationshipsList",
    "domainMyTasksContainer",
    "reviewObjectsContent",
    "homeTasksContainer",
    # Settings and shared dialogs
    "neo4jConnectionList",
    "lockReleaseName",
    "ucFileDialogFilesList",
    "llmGatewayList",
    "llmServingList",
    # Intelligence
    "patSavedList",
    "simScenariosList",
    "commCurrentBody",
    # Ontology evolution (agent proposals and evaluations)
    "evoFacts",
    "evoOps",
    "evoCitations",
    "evoEvaluation",
)


# ---------------------------------------------------------------- server side


def test_supported_languages_are_english_and_korean():
    assert SUPPORTED_UI_LANGS == ("en", "ko")


@pytest.mark.parametrize(
    "cookie,expected", [("ko", "ko"), ("en", "en"), (None, "en"), ("fr", "en"), ("", "en")]
)
def test_resolve_ui_lang_without_deploy_default(monkeypatch, cookie, expected):
    monkeypatch.delenv("ONTOBRICKS_UI_LANG", raising=False)
    assert resolve_ui_lang(cookie) == expected


@pytest.mark.parametrize("cookie,expected", [(None, "ko"), ("", "ko"), ("fr", "ko"), ("en", "en")])
def test_resolve_ui_lang_falls_back_to_deploy_default(monkeypatch, cookie, expected):
    monkeypatch.setenv("ONTOBRICKS_UI_LANG", "ko")
    assert resolve_ui_lang(cookie) == expected


def test_default_ui_lang_is_read_per_call(monkeypatch):
    monkeypatch.setenv("ONTOBRICKS_UI_LANG", "ko")
    assert default_ui_lang() == "ko"
    monkeypatch.setenv("ONTOBRICKS_UI_LANG", "en")
    assert default_ui_lang() == "en"


def test_unsupported_deploy_default_falls_back_to_english(monkeypatch):
    monkeypatch.setenv("ONTOBRICKS_UI_LANG", "fr")
    assert default_ui_lang() == "en"


# ---------------------------------------------------------------- rendered page


def _home_html(client, monkeypatch, cookie=None, env=None) -> str:
    if env is None:
        monkeypatch.delenv("ONTOBRICKS_UI_LANG", raising=False)
    else:
        monkeypatch.setenv("ONTOBRICKS_UI_LANG", env)
    client.cookies.clear()
    if cookie is not None:
        client.cookies.set(UI_LANG_COOKIE, cookie)
    return client.get("/", headers={"accept": "text/html"}).text


def test_english_page_does_not_load_the_korean_dictionary(client, monkeypatch):
    html = _home_html(client, monkeypatch, cookie="en")
    assert '<html lang="en"' in html
    assert "global/js/i18n-ko.js" not in html
    assert "global/js/i18n.js" in html


def test_korean_page_loads_the_dictionary_before_the_translator(client, monkeypatch):
    html = _home_html(client, monkeypatch, cookie="ko")
    assert '<html lang="ko"' in html
    assert html.index("global/js/i18n-ko.js") < html.index("global/js/i18n.js")


def test_deploy_default_applies_when_no_cookie_is_set(client, monkeypatch):
    html = _home_html(client, monkeypatch, env="ko")
    assert '<html lang="ko"' in html
    assert "global/js/i18n-ko.js" in html


def test_korean_browser_locale_without_cookie_renders_english(client, monkeypatch):
    monkeypatch.delenv("ONTOBRICKS_UI_LANG", raising=False)
    client.cookies.clear()
    html = client.get(
        "/", headers={"accept": "text/html", "accept-language": "ko-KR,ko;q=0.9"}
    ).text
    assert '<html lang="en"' in html
    assert "global/js/i18n-ko.js" not in html


def test_explicit_english_cookie_overrides_korean_deploy_default(client, monkeypatch):
    html = _home_html(client, monkeypatch, cookie="en", env="ko")
    assert '<html lang="en"' in html
    assert "global/js/i18n-ko.js" not in html


# ---------------------------------------------------------------- client-side language resolution

# Runs i18n.js resolveLang() with a stubbed cookie jar, <html lang> and a
# Korean browser locale (navigator.language / languages).
_RESOLVE_HARNESS = """
const fs = require('fs');
global.window = {};
global.navigator = { language: 'ko-KR', languages: ['ko-KR', 'ko'], userLanguage: 'ko-KR' };
global.document = {
    cookie: __COOKIE__,
    documentElement: {
        getAttribute(name) {
            if (name === 'lang') return __HTML_LANG__;
            if (name === 'data-ui-langs') return __UI_LANGS__;
            return null;
        }
    },
    addEventListener() {}
};
eval(fs.readFileSync(__SOURCE__, 'utf8'));
process.stdout.write(JSON.stringify(window.OB_I18N_CORE.resolveLang()));
"""


def _resolve_client_lang(cookie: str, html_lang, ui_langs: str = "en,ko") -> str:
    return _run_node(
        _RESOLVE_HARNESS.replace("__SOURCE__", json.dumps(str(I18N_JS)))
        .replace("__COOKIE__", json.dumps(cookie))
        .replace("__HTML_LANG__", json.dumps(html_lang))
        .replace("__UI_LANGS__", json.dumps(ui_langs))
    )


@needs_node
@pytest.mark.parametrize(
    "cookie,html_lang,expected",
    [
        ("", "en", "en"),  # no stored choice, server rendered the English default
        ("", None, "en"),  # no stored choice, no <html lang> at all
        ("ob_lang=ko", "en", "ko"),  # stored Korean choice wins
        ("ob_lang=en", "ko", "en"),  # stored English choice wins over a Korean deploy default
        ("other=1; ob_lang=ko", "en", "ko"),
        ("ob_lang=fr", "en", "en"),  # unsupported stored value is ignored
    ],
)
def test_client_lang_resolution(cookie, html_lang, expected):
    assert _resolve_client_lang(cookie, html_lang) == expected


@needs_node
def test_korean_browser_locale_alone_does_not_switch_to_korean():
    assert _resolve_client_lang("", "") == "en"


@needs_node
def test_client_reads_the_language_list_from_the_server():
    # A language the server lists on <html data-ui-langs> is accepted without
    # touching i18n.js; one it does not list is ignored.
    assert _resolve_client_lang("ob_lang=zh", "en", "en,ko,zh") == "zh"
    assert _resolve_client_lang("ob_lang=zh", "en", "en,ko") == "en"


def test_i18n_js_does_not_hardcode_the_language_list():
    src = I18N_JS.read_text(encoding="utf-8")
    assert "data-ui-langs" in src
    assert "['en', 'ko']" not in src


# ---------------------------------------------------------------- translation core


@needs_node
def test_exact_match_keeps_surrounding_whitespace():
    assert _translate(SAMPLE, ["  Save "]) == ["  저장 "]


@needs_node
def test_internal_whitespace_is_normalised_before_lookup():
    assert _translate(SAMPLE, ["12\n   entities"]) == ["엔티티 12개"]


@needs_node
def test_number_template_substitutes_digits():
    assert _translate(SAMPLE, ["42 entities"]) == ["엔티티 42개"]


@needs_node
def test_known_prefix_keeps_dynamic_detail_verbatim():
    assert _translate(SAMPLE, ["Error deleting relationship: HTTP 500"]) == [
        "관계 삭제 오류: HTTP 500"
    ]


@needs_node
def test_trailing_punctuation_falls_back_to_core_text():
    assert _translate(SAMPLE, ["Loading..."]) == ["불러오는 중..."]


@needs_node
def test_unknown_text_and_non_latin_text_are_left_alone():
    assert _translate(SAMPLE, ["Customer_42_xyz", "한국어", "123"]) == [None, None, None]


# ---------------------------------------------------------------- DOM walker / skip regions


@needs_node
def test_plain_ui_text_is_translated():
    out = _translate_tree("h('div', {}, h('button', { id: 'b' }, 'Save'))", ["b"])
    assert out["b"]["text"] == "저장"


@needs_node
def test_user_label_inside_skipped_region_stays_english():
    tree = "h('div', {}, h('div', { 'data-i18n-skip': '' }, h('span', { id: 'name' }, 'Save')))"
    assert _translate_tree(tree, ["name"])["name"]["text"] == "Save"


@needs_node
def test_attributes_inside_skipped_region_stay_english():
    tree = (
        "h('div', {}, h('div', { 'data-i18n-skip': '' },"
        " h('span', { id: 'name', title: 'Mapping' }, 'x')),"
        " h('span', { id: 'chrome', title: 'Mapping' }, 'y'))"
    )
    out = _translate_tree(tree, ["name", "chrome"])
    assert out["name"]["title"] == "Mapping"
    assert out["chrome"]["title"] == "매핑"


@needs_node
def test_node_added_later_inside_skipped_region_stays_english():
    # The MutationObserver hands each added node to translateTree directly.
    tree = "h('div', {}, h('div', { 'data-i18n-skip': '' }, h('b', { id: 'late' }, 'Save')))"
    out = _translate_tree(tree, ["late"], target="root.getElementById('late')")
    assert out["late"]["text"] == "Save"


@needs_node
def test_text_node_added_later_inside_skipped_region_stays_english():
    tree = "h('div', {}, h('div', { 'data-i18n-skip': '' }, h('b', { id: 'late' }, 'Save')))"
    call = "root.getElementById('late').childNodes[0]"
    assert _translate_tree(tree, ["late"], target=call)["late"]["text"] == "Save"


# ---------------------------------------------------------------- dictionary


def test_korean_dictionary_is_valid_and_non_trivial():
    ko = _ko_dict()
    assert len(ko) > 1000
    assert all(isinstance(v, str) and v.strip() for v in ko.values())


def test_korean_dictionary_preserves_number_placeholders():
    bad = [k for k, v in _ko_dict().items() if k.count("{n}") != v.count("{n}")]
    assert bad == []


def test_korean_dictionary_keys_are_normalised():
    bad = [k for k in _ko_dict() if k != re.sub(r"\s+", " ", k).strip()]
    assert bad == []


def test_every_menu_label_has_a_korean_translation():
    labels = set()

    def walk(node):
        if isinstance(node, dict):
            for key, value in node.items():
                if key in ("label", "title", "description", "tooltip") and isinstance(value, str):
                    labels.add(re.sub(r"\s+", " ", value).strip())
                else:
                    walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(json.loads(MENU_CONFIG.read_text(encoding="utf-8")))
    ko = _ko_dict()
    missing = sorted(label for label in labels - KEEP_IN_ENGLISH if label and label not in ko)
    assert missing == []


@pytest.mark.parametrize(
    "english,korean",
    [
        ("Ontology", "온톨로지"),
        ("Mapping", "매핑"),
        ("Knowledge Graph", "지식 그래프"),
        ("Registry", "레지스트리"),
        ("Settings", "설정"),
        ("Save", "저장"),
        ("Cancel", "취소"),
    ],
)
def test_core_glossary_terms(english, korean):
    assert _ko_dict()[english] == korean


# ---------------------------------------------------------------- coverage ratchet
#
# Every English UI string in the templates and in the main script call sites
# must either have a Korean entry or be listed in i18n_untranslated_baseline.json
# (product names, code tokens, sentence fragments split by inline markup). New
# strings therefore fail here instead of silently shipping untranslated, the
# way the Insights KPI labels did.

_ATTRS = ("placeholder", "title", "aria-label", "data-bs-original-title", "data-bs-title")
_SKIP_TAGS = {"script", "style", "code", "pre", "textarea", "svg", "kbd", "samp"}
_VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param"}
_VOID |= {"source", "track", "wbr"}
_JINJA = re.compile(r"\{\{.*?\}\}|\{%.*?%\}|\{#.*?#\}", re.S)
_TRAILING_PUNCT = re.compile(r"^(.*?)(\s*(?:\.\.\.|…|[:.!?])+)$")
_SCRIPT_CALL = re.compile(
    r"\b(?:showNotification|showConfirmDialog)\(\s*(['\"])((?:\\.|(?!\1).)*)\1"
)
_SCRIPT_OPTION = re.compile(
    r"\b(?:title|message|label|confirmText|cancelText)\s*:\s*(['\"])((?:\\.|(?!\1).)*)\1"
)


def _normalise(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _is_translated(dict_: dict, key: str) -> bool:
    """Python mirror of translateWith() in i18n.js (exact, {n}, prefix, punctuation)."""

    def lookup(k):
        return k in dict_ or (bool(re.search(r"\d", k)) and re.sub(r"\d+", "{n}", k) in dict_)

    if lookup(key):
        return True
    colon = key.find(": ")
    if colon > 0 and (lookup(key[: colon + 1]) or lookup(key[:colon])):
        return True
    m = _TRAILING_PUNCT.match(key)
    return bool(m and m[1] and lookup(m[1]))


class _TemplateText(HTMLParser):
    """Collect translatable text / attribute values, honouring the skip rules of i18n.js."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []  # True per open element inside a skipped subtree
        self.found = []

    def _visible(self):
        return not (self.stack and self.stack[-1])

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        skip = not self._visible() or tag in _SKIP_TAGS or a.get("translate") == "no"
        skip = skip or "data-i18n-skip" in a
        skip = skip or "notranslate" in (a.get("class") or "").split()
        skip = skip or a.get("contenteditable") in ("", "true")
        if not skip:
            self.found.extend(a[n] for n in _ATTRS if a.get(n))
            if tag == "input" and a.get("type") in ("button", "submit") and a.get("value"):
                self.found.append(a["value"])
        if tag not in _VOID:
            self.stack.append(skip)

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in _VOID and self.stack:
            self.stack.pop()

    def handle_endtag(self, tag):
        if tag not in _VOID and self.stack:
            self.stack.pop()

    def handle_data(self, data):
        if self._visible():
            self.found.append(data)


def _untranslated(pieces, dict_):
    out = set()
    for piece in pieces:
        key = _normalise(piece)
        if key and re.search(r"[A-Za-z]{2}", key) and not _is_translated(dict_, key):
            out.add(key)
    return out


def _untranslated_template_strings(dict_: dict) -> set:
    pieces = []
    for path in sorted(TEMPLATES.rglob("*.html")):
        raw = path.read_text(encoding="utf-8")
        raw = re.sub(r"<script\b.*?</script>", "", raw, flags=re.S | re.I)
        parser = _TemplateText()
        parser.feed(_JINJA.sub("\x00", raw))
        for found in parser.found:
            pieces.extend(found.split("\x00"))
    return _untranslated(pieces, dict_)


def _untranslated_script_strings(dict_: dict) -> set:
    pieces = []
    for path in sorted(STATIC.rglob("*.js")):
        if path.name.startswith("i18n") or VENDOR in path.parents:
            continue
        src = path.read_text(encoding="utf-8")
        for rx in (_SCRIPT_CALL, _SCRIPT_OPTION):
            for m in rx.finditer(src):
                text = m.group(2).replace("\\'", "'").replace('\\"', '"')
                if "<" not in text:
                    pieces.append(text)
    return _untranslated(pieces, dict_)


def _baseline(section: str) -> set:
    return set(json.loads(UNTRANSLATED_BASELINE.read_text(encoding="utf-8"))[section])


def test_new_template_strings_have_a_korean_translation():
    new = sorted(_untranslated_template_strings(_ko_dict()) - _baseline("templates"))
    assert new == [], "Add these to i18n-ko.js (or, if not UI copy, to the baseline)"


def test_new_script_strings_have_a_korean_translation():
    new = sorted(_untranslated_script_strings(_ko_dict()) - _baseline("scripts"))
    assert new == [], "Add these to i18n-ko.js (or, if not UI copy, to the baseline)"


@pytest.mark.parametrize("section", ["templates", "scripts"])
def test_untranslated_baseline_has_no_stale_entries(section):
    current = (
        _untranslated_template_strings(_ko_dict())
        if section == "templates"
        else _untranslated_script_strings(_ko_dict())
    )
    assert sorted(_baseline(section) - current) == []


# ---------------------------------------------------------------- wiring


def _opening_tag(html: str, element_id: str) -> str:
    m = re.search(r"<[a-zA-Z][^>]*\bid=\"" + re.escape(element_id) + r"\"[^>]*>", html)
    return m.group(0) if m else ""


@pytest.mark.parametrize("element_id", USER_CONTENT_ROOTS)
def test_user_content_roots_are_skip_regions(element_id):
    tags = [
        _opening_tag(p.read_text(encoding="utf-8"), element_id) for p in TEMPLATES.rglob("*.html")
    ]
    tags = [t for t in tags if t]
    assert tags, f"template element #{element_id} not found"
    assert all("data-i18n-skip" in t for t in tags)


def test_script_rendered_user_names_are_skip_regions():
    panels = (STATIC / "ontology/js/ontology-shared-panels.js").read_text(encoding="utf-8")
    # Entity / relationship names are skipped; static titles such as
    # "Ontology Overview" or "Add Entity" in the same slot stay translatable.
    assert '<span id="sharedPanelItemName">${' not in panels
    assert '<span id="sharedPanelItemName" data-i18n-skip>${escapeHtml(cls.name)}</span>' in panels
    assert '<span id="sharedPanelItemName" data-i18n-skip>${escapeHtml(prop.name)}</span>' in panels
    assert '<span id="sharedPanelItemName">Ontology Overview</span>' in panels
    comments = (STATIC_JS / "comments-panel.js").read_text(encoding="utf-8")
    assert '"oc-text oc-md" data-i18n-skip' in comments
    assert '"oc-author" data-i18n-skip' in comments


# Script-rendered user content introduced by 0.9.0 (entity panel rows, Generate
# review cards, entity import, Find Path, SHACL facets, business-rule and Job
# popups, LLM picker, audit diffs, version cards). (file, snippet) pairs.
SCRIPT_SKIP_MARKERS = (
    ("ontology/js/ontology-shared-panels.js", "<span data-i18n-skip>${escapeHtml(title)}</span>"),
    ("ontology/js/ontology-shared-panels.js", '"panel-item-meta" data-i18n-skip'),
    ("ontology/js/ontology-shared-panels.js", '"panel-item-desc" data-i18n-skip'),
    (
        "ontology/js/ontology-shared-panels.js",
        "<span data-i18n-skip>${escapeHtml(o.textContent.trim())}</span>",
    ),
    ("ontology/js/ontology-wizard-review.js", '"wizard-entity-label" data-i18n-skip'),
    ("ontology/js/ontology-wizard-review.js", '"wizard-chip" data-i18n-skip'),
    ("ontology/js/ontology-entity-import.js", "option.setAttribute('data-i18n-skip', '');"),
    ("ontology/js/ontology-entity-import.js", '"fw-semibold small mb-1" data-i18n-skip'),
    ("query/js/query-find-path.js", '"sg-find-path-picked-label" data-i18n-skip'),
    ("query/js/query-shacl-facets.js", '"small shacl-facet-message" data-i18n-skip'),
    ("query/js/query-business-rules.js", "<tbody data-i18n-skip>${rows}</tbody>"),
    ("query/js/query-dashboard.js", "<span data-i18n-skip>${escapeHtml(label)}</span>"),
    ("global/js/llm-endpoint-picker.js", "button.setAttribute('data-i18n-skip', '');"),
    ("domain/js/domain-audit.js", '"audit-diff-row" data-i18n-skip'),
    ("domain/js/domain-audit.js", '"audit-meta" data-i18n-skip'),
    ("domain/js/domain-versions.js", "description.setAttribute('data-i18n-skip', '');"),
    # 0.10.0 screens: term picker, entity hover card, Serve plan and rules, mapping panel.
    ("ontology/js/ontology-term-picker.js", "<strong data-i18n-skip>${esc(entry.label)}</strong>"),
    ("ontology/js/ontology-entity-import.js", "<strong data-i18n-skip>${entityName}</strong>"),
    ("ontology/js/ontology-entity-info.js", '"ob-entity-info-title" data-i18n-skip'),
    ("ontology/js/ontology-entity-info.js", '"ob-entity-info-chip" data-i18n-skip'),
    ("ontology/js/ontology-map.js", '"sharedPanelItemName" data-i18n-skip>${escapeHtml(g.label'),
    ("domain/js/domain-review-serve.js", "data-i18n-skip>' + esc(rule.name)"),
    ("domain/js/domain-review-serve.js", "data-i18n-skip>' + esc(item.name)"),
    ("mapping/js/mapping-design.js", '"panelItemName" data-i18n-skip>${escapeHtml(label)}'),
)


@pytest.mark.parametrize("path,snippet", SCRIPT_SKIP_MARKERS)
def test_script_rendered_090_user_content_is_skipped(path, snippet):
    assert snippet in (STATIC / path).read_text(encoding="utf-8")


def test_versions_card_list_translates_chrome_and_skips_user_fields():
    # Status badges and action buttons are chrome; only description / author are skipped.
    html = (TEMPLATES / "partials/domain/_domain_versions.html").read_text(encoding="utf-8")
    assert "data-i18n-skip" not in _opening_tag(html, "versionsCardList")


def test_slots_that_alternate_names_and_placeholders_toggle_the_skip_marker():
    navbar = (STATIC_JS / "navbar.js").read_text(encoding="utf-8")
    assert "currentDomainNameEl.toggleAttribute('data-i18n-skip', hasDomain);" in navbar
    assert "mapLabel.toggleAttribute('data-i18n-skip', hasDomain);" in navbar
    sparql = (STATIC / "query/js/query-execute.js").read_text(encoding="utf-8")
    assert "container.toggleAttribute('data-i18n-skip', rows.length > 0);" in sparql
    assert 'container.removeAttribute("data-i18n-skip");' in sparql


def test_name_slots_with_static_placeholder_are_skipped_only_while_showing_a_name():
    metadata = (STATIC / "domain/js/domain-metadata.js").read_text(encoding="utf-8")
    assert "tableNameEl.setAttribute('data-i18n-skip', '');" in metadata


def test_native_dialogs_are_not_wrapped():
    js = I18N_JS.read_text(encoding="utf-8")
    assert "window[name] =" not in js
    assert "'alert', 'confirm', 'prompt'" not in js


def test_language_cookie_is_secure_on_https():
    js = I18N_JS.read_text(encoding="utf-8")
    assert "location.protocol === 'https:'" in js
    assert "'; Secure'" in js


def test_i18n_scripts_load_after_permissions_and_before_navbar():
    html = BASE_HTML.read_text(encoding="utf-8")
    perms = html.index("global/js/permissions.js")
    dictionary = html.index("filename='global/js/i18n-' ~ _ui_lang ~ '.js'")
    core = html.index("global/js/i18n.js")
    navbar = html.index("global/js/navbar.js")
    assert perms < dictionary < core < navbar


def test_i18n_css_loads_before_permissions_css():
    html = BASE_HTML.read_text(encoding="utf-8")
    assert html.index("global/css/i18n.css") < html.index("global/css/permissions.css")


def test_user_menu_offers_every_supported_language():
    html = BASE_HTML.read_text(encoding="utf-8")
    assert "{% for _lang_code, _lang_label in ui_lang_choices() %}" in html
    assert 'data-ob-lang="{{ _lang_code }}"' in html
    assert ui_lang_choices() == [("en", "English"), ("ko", "한국어")]


def test_html_element_carries_the_language_config_for_i18n_js():
    html = BASE_HTML.read_text(encoding="utf-8")
    assert "data-ui-langs=\"{{ ui_lang_codes()|join(',') }}\"" in html
    assert 'data-default-lang="{{ default_ui_lang() }}"' in html
    assert 'data-lang-cookie="{{ ui_lang_cookie_name() }}"' in html
    assert ui_lang_cookie_name() == UI_LANG_COOKIE


def test_hidden_until_translated_has_a_reveal_failsafe():
    css = I18N_CSS.read_text(encoding="utf-8")
    assert ":not(.ob-i18n-ready) body" in css
    assert "animation: ob-i18n-reveal" in css


def test_skip_selectors_cover_code_editors_and_user_content():
    js = I18N_JS.read_text(encoding="utf-8")
    for selector in ("'code'", "'pre'", "'textarea'", "'svg'", "'[translate=\"no\"]'"):
        assert selector in js
    assert "'[data-i18n-skip]'" in js


def test_admin_only_navbar_dropdown_items_keep_flex_layout():
    # permissions.css reveals admin-only items with display:block, which broke
    # the icon + label flex row of navbar dropdowns (uneven icon spacing).
    css = (STATIC / "global/css/permissions.css").read_text(encoding="utf-8")
    rule = 'body[data-app-role="admin"] .dropdown-item[data-requires-app="admin"] {'
    start = css.index(rule)
    block = css[start : css.index("}", start)]
    assert "display: flex !important;" in block


def test_settings_ui_section_has_language_selector():
    html = (TEMPLATES / "settings.html").read_text(encoding="utf-8")
    ui = html[html.index('id="ui-section"') :]
    # The per-browser Language card sits above the admin-only branding card.
    assert ui.index('id="uiLanguageCard"') < ui.index("Admin only &ndash; applies to all users.")
    card = ui[ui.index('id="uiLanguageCard"') : ui.index("Admin only &ndash;")]
    assert "data-ob-lang-select" in card
    assert "{% for _lang_code, _lang_label in ui_lang_choices() %}" in card
    assert '<option value="{{ _lang_code }}" translate="no">{{ _lang_label }}</option>' in card


def test_language_select_switches_on_change():
    js = I18N_JS.read_text(encoding="utf-8")
    assert "[data-ob-lang-select]" in js
    assert "addEventListener('change'" in js


def test_settings_ui_cards_do_not_scroll_internally():
    css = (STATIC / "global/css/config.css").read_text(encoding="utf-8")
    start = css.index("#ui-section > .content-section > .card {")
    block = css[start : css.index("}", start)]
    assert "flex: 0 0 auto;" in block
    assert "overflow: visible;" in block


def test_explorer_empty_state_sits_outside_the_graph_skip_region():
    # #sgContainer is skipped (graph labels); its empty-state hint is UI text.
    script = (STATIC / "query/js/query-sigmagraph.js").read_text(encoding="utf-8")
    assert "container.insertAdjacentElement('afterend', placeholder);" in script
    assert "container.appendChild(placeholder);" not in script
