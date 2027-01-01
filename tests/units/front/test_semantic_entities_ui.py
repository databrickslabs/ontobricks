"""Semantic > Entities: layout and markup, run under node on the real scripts."""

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
global.window = global;
const utils = fs.readFileSync(UTILS, 'utf8');
vm.runInThisContext(utils.match(/const _HTML_ESCAPES[\\s\\S]*?};/)[0].replace('const ', 'var '));
vm.runInThisContext(utils.match(/function escapeHtml[\\s\\S]*?\\n}/)[0]);
vm.runInThisContext(fs.readFileSync(SCRIPT, 'utf8'));
const entity = (key, contexts, extra = {}) => ({
    key, name: key, label: key, emoji: '', description: '', contexts, attributes: [],
    kind: contexts.length > 1 ? 'shared' : 'unique',
    occurrences: contexts.map(context => ({ context, name: key, role: 'defined', uri: '', parent: '', origin: null, attributes: [], bridges: [] })),
    ...extra,
});
const contexts = ['a', 'b', 'c'].map(name => ({ name, version: '1', status: 'DRAFT', entity_count: 1 }));
const emit = value => process.stdout.write(JSON.stringify(value));
"""


def _run(code: str):
    prelude = f"const UTILS = {json.dumps(str(STATIC / 'global/js/utils.js'))};\n"
    prelude += f"const SCRIPT = {json.dumps(str(STATIC / 'semantic/js/semantic-entities.js'))};\n"
    out = subprocess.run(
        ["node", "-e", prelude + _PRELUDE + code], capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)


def test_entities_used_everywhere_sit_closer_to_the_centre():
    near, far = _run(
        """
        const map = EntityConstellation.layout(contexts, [entity('all', ['a', 'b', 'c']), entity('one', ['a'])]);
        emit(map.nodes.map(n => Math.hypot(n.x - map.cx, n.y - map.cy)));
        """
    )
    assert near < far


@pytest.mark.parametrize("count", [1, 40, 400])
def test_nodes_stay_on_the_canvas_and_never_overlap(count):
    result = _run(
        f"""
        const list = Array.from({{ length: {count} }}, (_, i) => entity('e' + i, i % 5 ? [contexts[i % 3].name] : ['a', 'b']));
        const map = EntityConstellation.layout(contexts, list);
        // Footprints: the circle plus its name, so the names never collide either.
        let nodeOverlaps = 0;
        map.nodes.forEach((a, i) => map.nodes.slice(i + 1).forEach(b => {{
            if (Math.abs(a.x - b.x) < a.hw + b.hw && Math.abs(a.y - b.y) < a.h + b.h) nodeOverlaps++;
        }}));
        let hubOverlaps = 0;
        const halfW = map.hubWidth / 2;
        map.nodes.forEach(n => map.hubs.forEach(h => {{
            if (Math.abs(n.x - h.x) < halfW + n.hw && Math.abs(n.y - h.y) < 20 + n.h) hubOverlaps++;
        }}));
        emit({{
            nodeOverlaps,
            hubOverlaps,
            inside: map.nodes.every(n => n.x > 0 && n.y > 0 && n.x < map.width && n.y < map.height),
        }});
        """
    )
    assert result == {"nodeOverlaps": 0, "hubOverlaps": 0, "inside": True}


def test_long_names_do_not_collide_under_their_circles():
    result = _run(
        """
        const names = ['tfeIntegration1.Parameter', 'tfeIntegration1.Term', 'totLPDC1.Term', 'Customerjourneyevent', 'Financial Document', 'Energy Asset'];
        const list = names.concat(Array.from({ length: 30 }, (_, i) => 'Entity number ' + i))
            .map((name, i) => entity(name, i % 2 ? ['a', 'b'] : [contexts[i % 3].name]));
        const map = EntityConstellation.layout(contexts, list);
        let collisions = 0;
        map.nodes.forEach((a, i) => map.nodes.slice(i + 1).forEach(b => {
            if (Math.abs(a.x - b.x) < a.hw + b.hw && Math.abs(a.y - b.y) < a.h + b.h) collisions++;
        }));
        emit({ collisions, widest: Math.max(...map.nodes.map(n => n.hw)) });
        """
    )
    assert result["collisions"] == 0
    assert result["widest"] <= 80


def test_layout_is_stable_between_two_loads():
    assert _run(
        """
        const list = Array.from({ length: 30 }, (_, i) => entity('e' + i, ['a', 'b']));
        const once = () => JSON.stringify(EntityConstellation.layout(contexts, list).nodes);
        emit(once() === once());
        """
    )


def test_markup_escapes_names():
    html = _run(
        """
        const bad = '<img src=x onerror=alert(1)>';
        const list = [entity(bad, ['a', 'b'], {
            description: bad, attributes: [{ name: bad, contexts: ['a'] }],
        })];
        SemanticEntities._data = { contexts, entities: list, current_context: 'a' };
        emit([
            SemanticEntities.mapHtml(contexts, list), SemanticEntities.matrixHtml(contexts, list),
            SemanticEntities.entityHtml(list[0]), SemanticEntities.contextHtml('a'),
        ].join(''));
        """
    )
    assert "<img" not in html
    assert "&lt;img" in html


def test_details_compare_attributes_without_the_linked_contexts():
    html = _run(
        """
        const e = entity('Customer', ['a', 'b', 'c'], { attributes: [{ name: 'id', contexts: ['a'] }] });
        e.occurrences[2].role = 'linked';
        SemanticEntities._data = { contexts, entities: [e], current_context: 'a' };
        emit(SemanticEntities.entityHtml(e));
        """
    )
    assert "1 of 2 contexts" in html
    assert '<span class="sem-ent-chip">a</span>' in html
    assert "a context that is not available" in html
    assert html.count("Open in Ontology") == 1


def test_large_registries_leave_single_context_entities_with_their_context():
    """Hundreds of entities used once would bury the shared ones."""
    drawn = _run(
        """
        const list = Array.from({ length: 300 }, (_, i) => entity('e' + i, i < 10 ? ['a', 'b'] : ['c']));
        SemanticEntities._data = { contexts, entities: list, current_context: 'a' };
        const shown = SemanticEntities._drawn(list);
        emit({ large: shown.length, small: SemanticEntities._drawn(list.slice(8, 20)).length,
               hub: SemanticEntities.mapHtml(contexts, shown).includes('1 entities') });
        """
    )
    assert drawn == {"large": 10, "small": 12, "hub": True}


def test_context_boxes_do_not_overlap_on_the_orbit():
    assert _run(
        """
        const many = Array.from({ length: 25 }, (_, i) => ({ name: 'c' + i, version: '1', status: '', entity_count: 0 }));
        const { hubs, hubWidth } = EntityConstellation.layout(many, []);
        emit(hubs.every((a, i) => hubs.slice(i + 1).every(b => Math.abs(a.x - b.x) >= hubWidth || Math.abs(a.y - b.y) >= 40)));
        """
    )


def test_every_entity_has_links_to_its_contexts_and_hubs_appear_once():
    result = _run(
        """
        const shared = entity('Customer', ['a', 'b', 'c'], { definitions: [['a', 'b'], ['c']] });
        shared.occurrences[0].bridges = [{ context: 'b', entity: 'Customer' }];
        shared.occurrences[1].role = 'linked';
        const solo = entity('Invoice', ['c']);
        const html = SemanticEntities.mapHtml(contexts, [shared, solo]);
        const hubCount = (html.match(/<g class="sem-ent-hub/g) || []).length;
        const linkCount = (html.match(/class="sem-ent-link/g) || []).length;
        emit({
            hubCount,
            linkCount,
            hasSolo: html.includes('data-entity="Invoice" data-context="c"'),
            hasVirtual: html.includes('usage-virtual'),
            hasBridge: html.includes('usage-bridge'),
            hasDuplicate: html.includes('usage-full_duplicate'),
            hubLabels: [...html.matchAll(/sem-ent-hub-meta[^>]*>([^<]*)</g)].map(m => m[1]),
        });
        """
    )
    assert result == {
        "hubCount": 3,
        "linkCount": 4,
        "hasSolo": True,
        "hasVirtual": True,
        "hasBridge": True,
        "hasDuplicate": True,
        "hubLabels": ["1 entities", "1 entities", "1 entities"],
    }


def test_entity_details_are_split_into_definition_contexts_and_attributes_tabs():
    html = _run(
        """
        const e = entity('Customer', ['a', 'b'], { attributes: [{ name: 'id', contexts: ['a'] }] });
        SemanticEntities._data = { contexts, entities: [e], current_context: 'a' };
        emit(SemanticEntities.entityHtml(e));
        """
    )
    for tab in ("sem-ent-tab-def", "sem-ent-tab-ctx", "sem-ent-tab-attr", "ob-tabs--compact"):
        assert tab in html


def test_contexts_tab_groups_the_contexts_by_usage():
    groups = _run(
        """
        const e = entity('Customer', ['a', 'b', 'c'], { definitions: [['a'], ['b'], ['c']] });
        e.occurrences[1].role = 'linked';
        SemanticEntities._data = { contexts, entities: [e], current_context: '' };
        const html = SemanticEntities.entityHtml(e);
        emit(html.split('<section').slice(1).map(part => [
            part.match(/<\\/i>([^<]*)<\\/h6>/)[1],
            [...part.matchAll(/<strong>([^<]*)</g)].map(m => m[1]),
        ]));
        """
    )
    assert groups == [["Virtual entity (1)", ["b"]], ["Full duplicate (2)", ["a", "c"]]]


def test_attributes_name_the_contexts_that_have_them():
    html = _run(
        """
        const e = entity('Customer', ['a', 'b', 'c'], { attributes: [
            { name: 'id', contexts: ['a', 'b', 'c'] }, { name: 'email', contexts: ['a', 'b'] }, { name: 'vat', contexts: ['c'] },
        ] });
        SemanticEntities._data = { contexts, entities: [e], current_context: '' };
        emit(SemanticEntities.entityHtml(e).split('id="sem-ent-pane-attr"')[1]);
        """
    )
    every, several, one = html.split("<section")[1:]
    assert "In every context (1)" in every and "sem-ent-chip\"" not in every
    assert "In several contexts (1)" in several and "2 of 3 contexts" in several
    assert "In one context (1)" in one and ">c</span>" in one


def test_detail_tabs_are_not_squeezed_by_long_content():
    css = (STATIC / "semantic/css/semantic-entities.css").read_text(encoding="utf-8")
    rule = css.split(".sem-ent-detail .sem-ent-detail-tabs {")[1].split("}")[0]
    assert "flex-shrink: 0" in rule and "position: sticky" in rule


def test_virtual_entity_with_stored_attributes_counts_in_the_comparison():
    html = _run(
        """
        const e = entity('Customer', ['a', 'b', 'c'], { attributes: [{ name: 'id', contexts: ['a', 'c'] }] });
        e.occurrences[2].role = 'linked';
        SemanticEntities._data = { contexts, entities: [e], current_context: '' };
        emit(SemanticEntities.entityHtml(e));
        """
    )
    assert "2 of 3 contexts" in html
    assert "In every context" not in html


def test_duplicate_distinguishes_full_simple_and_different_names():
    result = _run(
        """
        const full = entity('Customer', ['a', 'b'], { definitions: [['a'], ['b']] });
        full.occurrences[0].name = 'Customer';
        full.occurrences[0].attributes = ['email', 'id'];
        full.occurrences[1].name = 'customer';
        full.occurrences[1].attributes = ['id', 'email'];

        const simple = entity('Customer', ['a', 'b'], { definitions: [['a'], ['b']] });
        simple.occurrences[0].name = 'Customer';
        simple.occurrences[0].attributes = ['id', 'email'];
        simple.occurrences[1].name = 'CUSTOMER';
        simple.occurrences[1].attributes = ['id', 'phone'];

        const diffName = entity('ContractStatus', ['a', 'b'], { definitions: [['a'], ['b']] });
        diffName.occurrences[0].name = 'Contract_Status';
        diffName.occurrences[0].attributes = ['code'];
        diffName.occurrences[1].name = 'ContractStatus';
        diffName.occurrences[1].attributes = ['code'];

        const solo = entity('Invoice', ['a']);
        const sharedIri = entity('Order', ['a', 'b'], { definitions: [['a', 'b']] });

        emit({
            full: full.occurrences.map(o => SemanticEntities._usage(full, o)),
            simple: simple.occurrences.map(o => SemanticEntities._usage(simple, o)),
            diffName: diffName.occurrences.map(o => SemanticEntities._usage(diffName, o)),
            solo: solo.occurrences.map(o => SemanticEntities._usage(solo, o)),
            sharedIri: sharedIri.occurrences.map(o => SemanticEntities._usage(sharedIri, o)),
        });
        """
    )
    assert result == {
        "full": ["full_duplicate", "full_duplicate"],
        "simple": ["simple_duplicate", "simple_duplicate"],
        "diffName": ["one_context", "one_context"],
        "solo": ["one_context"],
        "sharedIri": ["shared_iri", "shared_iri"],
    }


def test_links_stop_at_circle_and_context_box_edges():
    result = _run(
        """
        const list = [entity('Customer', ['a', 'b'])];
        const map = EntityConstellation.layout(contexts, list);
        const html = SemanticEntities.mapHtml(contexts, list);
        const node = map.nodes[0];
        const hub = map.hubs.find(h => h.context.name === 'a');
        const m = html.match(/data-context="a"\\s+x1="([^"]+)" y1="([^"]+)" x2="([^"]+)" y2="([^"]+)"/);
        const [x1, y1, x2, y2] = m.slice(1).map(Number);
        const dNode = Math.hypot(x1 - node.x, y1 - node.y);
        const onBoxX = Math.abs(Math.abs(x2 - hub.x) - map.hubWidth / 2) < 0.2;
        const onBoxY = Math.abs(Math.abs(y2 - hub.y) - 20) < 0.2;
        emit({ onCircle: Math.abs(dNode - node.r) < 0.2, onBox: onBoxX || onBoxY });
        """
    )
    assert result == {"onCircle": True, "onBox": True}


def test_all_versions_grouped_by_context_in_map_and_details():
    result = _run(
        """
        const multiContexts = [{
            name: 'sales', version: '2.0', status: 'DRAFT', entity_count: 1, version_count: 2,
            versions: [{ version: '2.0', status: 'DRAFT', entity_count: 1 }, { version: '1.0', status: 'PUBLISHED', entity_count: 1 }],
        }];
        const e = entity('Customer', ['sales'], {
            occurrences: [
                { context: 'sales', version: '2.0', status: 'DRAFT', name: 'Customer', role: 'defined', uri: '', parent: '', origin: null, attributes: [], bridges: [] },
                { context: 'sales', version: '1.0', status: 'PUBLISHED', name: 'Customer', role: 'defined', uri: '', parent: '', origin: null, attributes: [], bridges: [] },
            ],
        });
        SemanticEntities._data = { contexts: multiContexts, entities: [e], current_context: '' };
        const mapHtml = SemanticEntities.mapHtml(multiContexts, [e]);
        const detailHtml = SemanticEntities.entityHtml(e);
        emit({
            hubMeta: mapHtml.includes('1 entities · 2v'),
            groupedVersions: detailHtml.includes('v2.0 draft, v1.0 published'),
            oneContextBlock: (detailHtml.match(/class="sem-ent-occurrence/g) || []).length === 1,
        });
        """
    )
    assert result == {"hubMeta": True, "groupedVersions": True, "oneContextBlock": True}


def test_matrix_scrolls_inside_its_pane():
    """A scroller as tall as its rows hides the horizontal scrollbar below the last one."""
    css = (STATIC / "semantic/css/semantic-entities.css").read_text(encoding="utf-8")
    pane = css.split("#sem-ent-pane-matrix.active {")[1].split("}")[0]
    assert "height: 100%" in pane and "flex-direction: column" in pane
    matrix = css.split("\n#semEntMatrix {")[1].split("}")[0]
    assert "min-height: 0" in matrix and "overflow: auto" in matrix
    assert "#semEntMatrix::-webkit-scrollbar {" in css
