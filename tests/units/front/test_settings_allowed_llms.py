"""Behaviour of the Allowed LLMs transfer lists, run in Node on a stub DOM."""

import json
import subprocess
from pathlib import Path

SCRIPT = (
    Path(__file__).resolve().parents[3]
    / "src/front/static/config/js/settings-allowed-llms.js"
)
GW = {"name": "c.s.gw", "kind": "ai_gateway"}
EP_A = {"name": "ep-a", "kind": "serving"}
EP_B = {"name": "ep-b", "kind": "serving"}

_HARNESS = """
const fs = require('fs'), vm = require('vm');
const make = () => {
    const handlers = {}, classes = new Set(['d-none']);
    const node = {
        dataset: {}, value: '', textContent: '', checked: false, children: [],
        addEventListener: (type, fn) => { handlers[type] = fn; },
        fire: (type) => handlers[type](),
        appendChild: (child) => node.children.push(child),
        replaceChildren: () => { node.children = []; },
        classList: {
            toggle: (c, on) => (on ? classes.add(c) : classes.delete(c)),
            contains: (c) => classes.has(c),
        },
        get options() { return node.children.flatMap((group) => group.children); },
        get selectedOptions() { return node.options.filter((o) => o.selected); },
    };
    return node;
};
const nodes = {}, posts = [];
const $ = (id) => (nodes[id] ||= make());
const context = {
    console: { error() {} },
    document: { getElementById: $, createElement: make },
    fetch: async (url, init) => {
        if (init.method === 'POST') {
            posts.push(JSON.parse(init.body).allowed_llm_endpoints);
            return { ok: true, json: async () => ({ success: true }) };
        }
        const body = url.startsWith('/settings') ? STORED : { endpoints: FOUND };
        return { ok: true, json: async () => body };
    },
};
context.window = context;
vm.createContext(context);
vm.runInContext(fs.readFileSync(SCRIPT, 'utf8'), context);
const names = (id) => $(id).options.map((o) => o.textContent);
const pick = (id, name) => {
    $(id).options.find((o) => o.textContent === name).selected = true;
    $(id).fire('change');
};
const lists = () => [names('allowedLlmsAvailable'), names('allowedLlmsSelected')];
(async () => {
    await context.AllowedLlms.load();
    const out = await (async () => { BODY })();
    process.stdout.write(JSON.stringify(out));
})();
"""


def _run(body, allowed=(EP_A,), found=(GW, EP_A, EP_B), success=True):
    stored = {"success": success, "allowed_llm_endpoints": list(allowed)}
    harness = (
        _HARNESS.replace("SCRIPT", json.dumps(str(SCRIPT)))
        .replace("STORED", json.dumps(stored))
        .replace("FOUND", json.dumps(list(found)))
        .replace("BODY", body)
    )
    result = subprocess.run(
        ["node", "-e", harness], check=True, capture_output=True, text=True
    )
    return json.loads(result.stdout)


def test_saved_llms_show_on_the_right_and_the_others_on_the_left():
    assert _run("return lists();") == [["c.s.gw", "ep-b"], ["ep-a"]]


def test_select_and_unselect_move_items_and_save_persists_them():
    out = _run(
        "pick('allowedLlmsAvailable', 'c.s.gw'); $('allowedLlmsAdd').fire('click');"
        "pick('allowedLlmsSelected', 'ep-a'); $('allowedLlmsRemove').fire('click');"
        "const error = await context.AllowedLlms.save();"
        "return { lists: lists(), error, posts };"
    )
    assert out == {"lists": [["ep-a", "ep-b"], ["c.s.gw"]], "error": "", "posts": [[GW]]}


def test_buttons_are_enabled_only_with_a_selection():
    out = _run(
        "const before = $('allowedLlmsAdd').disabled;"
        "pick('allowedLlmsAvailable', 'ep-b');"
        "return [before, $('allowedLlmsAdd').disabled, $('allowedLlmsRemove').disabled];"
    )
    assert out == [True, False, True]


def test_filter_applies_to_the_left_list_only():
    out = _run(
        "$('allowedLlmsSearch').value = 'GW'; $('allowedLlmsSearch').fire('input');"
        "return [...lists(), $('allowedLlmsAvailableCount').textContent];"
    )
    assert out == [["c.s.gw"], ["ep-a"], "1 of 2"]


def test_saved_llm_missing_from_the_workspace_stays_listed():
    out = _run("return lists();", found=(EP_B,))
    assert out == [["ep-b"], ["ep-a (not found in workspace)"]]


def test_restricting_to_nothing_is_refused():
    out = _run(
        "$('allowedLlmsRestrict').checked = true;"
        "return [await context.AllowedLlms.save(), posts];",
        allowed=(),
    )
    assert "at least one" in out[0] and out[1] == []


def test_unticking_the_restriction_saves_an_empty_list():
    out = _run(
        "$('allowedLlmsRestrict').checked = false;"
        "await context.AllowedLlms.save(); return posts;"
    )
    assert out == [[]]


def test_an_unreadable_setting_is_never_overwritten():
    assert _run("await context.AllowedLlms.save(); return posts;", success=False) == []
