"""Explorer: a collapsed ontology group is one super-node (issue #388).

The real script runs under node with a stub DOM, graph and renderer, so these
tests cover the graph that is drawn and the expand and collapse actions.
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
    dataset: {}, style: {}, innerHTML: '', textContent: '', className: '', value: '',
    checked: undefined, listeners: {}, children: [],
    classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    addEventListener() {}, setAttribute() {}, removeAttribute() {}, appendChild() {},
    querySelector: () => null, querySelectorAll: () => [],
    getBoundingClientRect: () => ({ width: 800, height: 600 }),
});
global.document = {
    readyState: 'complete', documentElement: { dataset: {} }, body: makeEl(),
    getElementById: id => (elements[id] = elements[id] || makeEl()),
    createElement: makeEl, createTextNode: text => ({ text: String(text) }),
    querySelector: () => null, querySelectorAll: () => [],
    addEventListener() {}, dispatchEvent() {},
};

class Graph {
    constructor() { this.nodes = new Map(); this.edges = []; }
    get order() { return this.nodes.size; }
    get size() { return this.edges.length; }
    hasNode(id) { return this.nodes.has(id); }
    addNode(id, attrs) {
        if (this.nodes.has(id)) throw new Error('duplicate node ' + id);
        this.nodes.set(id, attrs);
    }
    addEdge(source, target, attrs) { this.edges.push({ source, target, attrs }); }
    getNodeAttributes(id) { return this.nodes.get(id); }
    setNodeAttribute(id, key, value) { this.nodes.get(id)[key] = value; }
    forEachEdge(fn) { this.edges.forEach((e, i) => fn(i, e.attrs, e.source, e.target)); }
    forEachNode(fn) { this.nodes.forEach((attrs, id) => fn(id, attrs)); }
    forEachNeighbor(id, fn) {
        new Set(this.edges.flatMap(e =>
            e.source === id ? [e.target] : e.target === id ? [e.source] : []
        )).forEach(n => fn(n, this.nodes.get(n)));
    }
}
global.graphology = { Graph };
let graph, handlers;
global.Sigma = class {
    constructor(drawn) { graph = drawn; handlers = {}; }
    on(type, fn) { handlers[type] = fn; }
    getCamera() { return { getState: () => ({}), setState() {}, animate() {} }; }
    refresh() {} kill() {} getNodeDisplayData() { return null; }
};
const settle = () => new Promise(resolve => setTimeout(resolve, 5));
const load = p => vm.runInThisContext(fs.readFileSync(p, 'utf8'), { filename: p });
"""

GROUPS = [
    {
        "name": "party",
        "label": "Party",
        "icon": "P",
        "members": ["Customer", "Supplier"],
    },
    {"name": "geo__v2", "label": "Geography", "icon": "G", "members": ["Country"]},
]

# c1 - c2 - s1 are linked, c3 and s2 are not linked to any other member.
NODES = [("c1", "Customer"), ("c2", "Customer"), ("c3", "Customer")]
NODES += [("s1", "Supplier"), ("s2", "Supplier"), ("fr", "Country"), ("de", "Country")]
NODES += [("o1", "Order")]
LINKS = [("c1", "c2", "knows"), ("c2", "s1", "buysFrom")]
LINKS += [("o1", "c1", "placedBy"), ("o1", "c3", "placedBy"), ("c1", "fr", "livesIn")]
PARTY = ["c1", "c2", "c3", "s1", "s2"]


def _explorer(body):
    """Draw the sample graph with both groups collapsed, run *body*, return ``out``."""
    nodes = [{"id": i, "label": i, "type": t} for i, t in NODES]
    links = [{"source": s, "target": t, "predicate": p} for s, t, p in LINKS]
    scripts = [
        "global/js/utils.js",
        "query/js/query-type-groups.js",
        "query/js/query-sigmagraph.js",
    ]
    source = "\n".join(
        [
            _PRELUDE,
            f"global.d3NodesData = {json.dumps(nodes)};",
            f"global.d3LinksData = {json.dumps(links)};",
            f"global.fetch = async () => ({{ ok: true, json: async () => ({{ success: true, groups: {json.dumps(GROUPS)} }}) }});",
            *(f"load({json.dumps(str(STATIC / path))});" for path in scripts),
            """
            const drawn = () => Object.fromEntries([...graph.nodes].map(([id, a]) => [id, a.label]));
            const members = label => [...graph.nodes.values()]
                .filter(a => a._isGroup && a._data.label === label).map(a => [...a._memberIds].sort());
            const superNode = label => [...graph.nodes].find(([, a]) => a._isGroup && a._data.label === label)[0];
            const doubleClick = node => handlers.doubleClickNode({ node });
            """,
            f"""(async () => {{
                SigmaGraph.refresh(); await settle();
                SigmaGraph.collapseAllGroups(); await settle();
                let out; {body}
                emit(out);
            }})();""",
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


def test_group_is_one_super_node_with_its_member_count():
    out = _explorer(
        "out = { labels: Object.values(drawn()), party: members('Party') };"
    )
    assert sorted(out["labels"]) == ["G Geography (2)", "P Party (5)", "📦 o1"]
    assert out["party"] == [PARTY]


def test_links_to_the_members_are_merged_on_the_super_node():
    edges = _explorer(
        "const name = id => graph.getNodeAttributes(id).label;"
        "out = graph.edges.map(e => [name(e.source), e.attrs.predicateKey, name(e.target)]);"
    )
    assert edges == [
        ["📦 o1", "placedBy", "P Party (5)"],
        ["P Party (5)", "livesIn", "G Geography (2)"],
    ]


def test_expanding_a_group_shows_all_its_members_only():
    out = _explorer("doubleClick(superNode('Party')); out = Object.keys(drawn());")
    assert set(PARTY) <= set(out)
    assert not {"fr", "de"} & set(out)
    assert len(out) == len(PARTY) + 2


def test_double_click_on_a_member_folds_the_whole_group_again():
    # c3 is not linked to the other members, so following links would miss them.
    out = _explorer(
        "doubleClick(superNode('Party')); doubleClick('c3'); out = members('Party');"
    )
    assert out == [PARTY]


def test_group_stays_in_place_when_folded_and_expanded():
    # The name holds the separator the layout used to split the node id on.
    out = _explorer("""
        const id = superNode('Geography');
        Object.assign(graph.getNodeAttributes(id), { x: 5000, y: 5000 });
        graph.forEachNode((n, a) => { if (n !== id) Object.assign(a, { x: 0, y: 0 }); });
        doubleClick(id);
        out = graph.getNodeAttributes('de');
        """)
    # de has no links: it is placed next to where its group was, not at random.
    assert abs(out["x"] - 5000) <= 20
    assert abs(out["y"] - 5000) <= 20
