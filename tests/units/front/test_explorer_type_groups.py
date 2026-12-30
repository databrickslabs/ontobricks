"""Entity-centric Explorer layout (#331): query-type-groups.js run in node."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
]

GROUPS_JS = (
    Path(__file__).resolve().parents[3]
    / "src/front/static/query/js/query-type-groups.js"
)

# A study with 20 of 60 milestones loaded, 3 countries, one sponsor, and a
# site behind country c0. Milestone m00 also has a task.
SCENARIO = r"""
var X = 'http://ex/', S = X + 'study';
var nodes = [{ id: S, type: 'Study', typeUri: X + 'Study' }], links = [];
function add(id, type, source, target, pred) {
    nodes.push({ id: id, type: type, typeUri: X + type });
    links.push({ source: source, target: target, predicate: pred, predicateUri: X + pred });
}
for (var i = 0; i < 20; i++) add(X + 'm' + i, 'Milestone', X + 'm' + i, S, 'belongsTo');
for (var j = 0; j < 3; j++) add(X + 'c' + j, 'Country', S, X + 'c' + j, 'inCountry');
add(X + 'sp', 'Sponsor', S, X + 'sp', 'sponsoredBy');
add(X + 'site', 'Site', X + 'site', X + 'c0', 'locatedIn');
add(X + 'task', 'Task', X + 'task', X + 'm0', 'partOf');
var counts = ExplorerTypeGroups.buildCountIndex([
    { seed: S, entity_type: X + 'Milestone', predicate: X + 'belongsTo', direction: 'in',
      count: 60 },
    { seed: S, entity_type: X + 'Sponsor', predicate: X + 'sponsoredBy', direction: 'out',
      count: 4 }
]);
function run(focus, expanded) {
    var layout = ExplorerTypeGroups.compute(nodes, links, focus, new Set(expanded), counts);
    if (!layout) return null;
    var groups = {};
    Object.keys(layout.groups).forEach(function (k) {
        var g = layout.groups[k];
        groups[ExplorerTypeGroups.label(g)] = { loaded: g.loaded, expanded: g.expanded, key: k };
    });
    var visible = Array.from(layout.visible).sort();
    return { visible: visible, groups: groups, memberToKey: layout.memberToKey };
}
var collapsed = run([S], []);
var expanded = run([S], [collapsed.groups['Milestone (60)'].key]);
console.log(JSON.stringify({ collapsed: collapsed, expanded: expanded, missing: run([X], []) }));
"""


@pytest.fixture(scope="module")
def layouts():
    script = GROUPS_JS.read_text(encoding="utf-8") + SCENARIO
    out = subprocess.run(
        ["node", "-e", script], capture_output=True, text=True, check=True
    )
    return json.loads(out.stdout)


def test_neighbours_fold_by_type_with_true_counts(layouts):
    collapsed = layouts["collapsed"]
    assert {
        k: (g["loaded"], g["expanded"]) for k, g in collapsed["groups"].items()
    } == {
        "Milestone (60)": (20, False),
        "Country (3)": (3, False),
        # One sponsor loaded but four in the graph: still a group, so Show more can load the rest.
        "Sponsor (4)": (1, False),
    }
    # Members and what sits behind them stay hidden.
    assert collapsed["visible"] == ["http://ex/study"]


def test_expanding_a_group_unfolds_one_level(layouts):
    expanded = layouts["expanded"]
    assert expanded["groups"]["Milestone (60)"]["expanded"] is True
    assert "http://ex/m0" in expanded["visible"]
    assert "http://ex/task" in expanded["visible"]  # single neighbour of a member
    assert "http://ex/site" not in expanded["visible"]  # still behind Country (3)
    assert (
        expanded["memberToKey"]["http://ex/m0"]
        == expanded["groups"]["Milestone (60)"]["key"]
    )


def test_no_layout_without_a_loaded_focus(layouts):
    assert layouts["missing"] is None
