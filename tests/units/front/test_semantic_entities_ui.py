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
    occurrences: contexts.map(context => ({ context, role: 'defined', uri: '', parent: '', origin: null, bridges: [] })),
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
def test_nodes_stay_on_the_canvas_and_barely_overlap(count):
    result = _run(
        f"""
        const list = Array.from({{ length: {count} }}, (_, i) => entity('e' + i, i % 5 ? [contexts[i % 3].name] : ['a', 'b']));
        const map = EntityConstellation.layout(contexts, list);
        let overlaps = 0;
        map.nodes.forEach((a, i) => map.nodes.slice(i + 1).forEach(b => {{
            if (Math.hypot(a.x - b.x, a.y - b.y) < a.r + b.r) overlaps++;
        }}));
        emit({{ overlaps, inside: map.nodes.every(n => n.x > 0 && n.y > 0 && n.x < map.width && n.y < map.height) }});
        """
    )
    assert result["inside"] is True
    assert result["overlaps"] <= count * 0.05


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
    assert "●○<" in html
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
               hub: SemanticEntities.mapHtml(contexts, shown).includes('290 only here') });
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
