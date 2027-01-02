"""property-pairs.js: one relationship over several source/target pairs (#286)."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3] / "src/front"
STATIC = ROOT / "static"
PAIRS = STATIC / "global/js/property-pairs.js"

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is required"),
]

SETUP = """
const BASE = 'http://t.org/o#', CREATOR = 'http://purl.org/dc/terms/creator';
const classes = ['Document', 'Person', 'Dataset', 'Agent'].map(n => ({ name: n, label: n, uri: BASE + n }));
const DOC = { domain: 'Document', range: 'Person' }, DATA = { domain: 'Dataset', range: 'Agent' };
const creator = () => ({ name: 'creator', uri: CREATOR, type: 'ObjectProperty', ...DOC,
                         usages: [{ ...DOC }, { ...DATA }] });
const mapping = (s, t, sql) => ({ property: CREATOR, source_class: BASE + s, target_class: BASE + t, sql_query: sql });
const state = (rels) => ({ loadedOntology: { classes, properties: [creator()] },
                           config: { entities: [], relationships: rels } });
const P = window.PropertyPairs;
"""


def _run(expression, *extra):
    code = "globalThis.window = globalThis; globalThis.addEventListener = () => {};\n"
    code += "globalThis.document = { addEventListener() {} };\n" + PAIRS.read_text(encoding="utf-8")
    code += "".join((STATIC / f).read_text(encoding="utf-8") for f in extra)
    code += SETUP + f"\nconsole.log(JSON.stringify((() => {{ {expression} }})()));"
    out = subprocess.run(["node", "-e", code], capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.splitlines()[-1])


def test_edits_follow_the_backend_rules():
    renamed, added, single = _run("""
        const a = creator(); P.renameClass(a, 'Dataset', 'Corpus');
        const b = creator(); P.add(b, 'Document', 'Agent'); P.add(b, 'Document', 'Agent');
        const c = { name: 'x', domain: 'A', range: 'B' }; P.renameClass(c, 'A', 'Z');
        return [a, b, c];""")
    assert renamed["usages"][1] == {"domain": "Corpus", "range": "Agent"}
    assert len(added["usages"]) == 3
    assert single == {"name": "x", "domain": "Z", "range": "B"}


def test_deleting_classes_keeps_the_other_pairs():
    left, none = _run("""
        return [P.withoutClasses([creator(), { name: 'x', domain: 'Document', range: 'B' }], new Set(['Document'])),
                P.withoutClasses([creator()], new Set(['Document', 'Agent']))];""")
    assert [(p["name"], p["domain"], "usages" in p) for p in left] == [("creator", "Dataset", False)]
    assert none == []


def test_sync_gives_each_pair_its_own_row_and_mapping():
    result = _run("""
        const s = state([mapping('Document', 'Person', 'A'), mapping('Dataset', 'Agent', 'B')]);
        P.sync(s); P.sync(s);
        return s.loadedOntology.properties.map(p => [p.domain,
            s.config.relationships.filter(m => m.property === p.uri).map(m => m.sql_query)]);""")
    assert result == [["Document", ["A"]], ["Dataset", ["B"]]]


def test_nothing_page_only_reaches_the_server():
    config = _run("""
        const s = state([mapping('Document', 'Person', 'A')]);
        P.sync(s);
        s.config.relationships.push({ property: s.loadedOntology.properties[1].uri, sql_query: 'NEW' });
        return P.configToServer(s);""")
    assert [(m["property"], m["source_class"], m["sql_query"]) for m in config["relationships"]] == [
        ("http://purl.org/dc/terms/creator", "http://t.org/o#Document", "A"),
        ("http://purl.org/dc/terms/creator", "http://t.org/o#Dataset", "NEW"),
    ]


def test_single_pair_mapping_is_sent_untouched():
    sent = _run("""
        const s = { loadedOntology: { classes, properties: [{ name: 'x', uri: 'u', ...DOC }] },
                    config: { relationships: [{ property: 'u', source_class: 'old' }] } };
        P.sync(s); return P.configToServer(s).relationships;""")
    assert sent == [{"property": "u", "source_class": "old"}]


def test_exclusion_covers_every_pair_on_screen():
    flags = _run("""
        Object.assign(MappingState, state([mapping('Document', 'Person', 'A'), mapping('Dataset', 'Agent', 'B')]));
        _stampExcludedFlags();
        markExcludedLocally([], [CREATOR]);
        return [MappingState.loadedOntology.properties.map(p => p.excluded),
                MappingState.config.relationships.map(m => m.excluded)];""",
                 "global/js/mapping-core.js")
    assert flags == [[True, True], [True, True]]


def test_exclude_unmapped_spares_a_relationship_with_a_live_pair():
    one, both = _run("""
        const s = state([]); P.sync(s);
        const run = names => computeUnmappedExcludeTargets(classes, s.loadedOntology.properties,
            names.map(n => ({ ontology_class: BASE + n, sql_query: 'x' }))).relationshipUris;
        return [run(['Dataset', 'Agent']), run(['Person', 'Agent'])];""",
                     "global/js/mapping-core.js")
    assert one == []
    assert both == ["http://purl.org/dc/terms/creator"]


def test_inherited_relations_read_every_pair():
    rows = _run("return outgoingRelationsForClass(classes, [creator()], 'Dataset').map(r => r.range);",
                "global/js/ontology-inheritance.js")
    assert rows == ["Agent"]


@pytest.mark.parametrize("page", ["ontology.html", "dtwin.html", "intelligence.html"])
def test_helper_is_loaded_before_its_users(page):
    html = (ROOT / "templates" / page).read_text(encoding="utf-8")
    helper = html.index("property-pairs.js")
    for user in ("mapping-core.js", "ontology-inheritance.js", "ontology-shared-panels.js\"",
                 "query-ontology-viewer.js", "query-cohorts.js'"):
        if user in html:
            assert helper < html.index(user)
