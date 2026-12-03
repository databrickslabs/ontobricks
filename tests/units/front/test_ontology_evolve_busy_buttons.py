"""Ontology → Evolve action buttons show a spinner and cannot be double-clicked.

Every action that calls the backend disables its button and shows an inline
Bootstrap spinner while the request runs, then restores the label (also on
failure). ``select()`` ("Use this join") also disables the alternatives and
ignores a second call while the first one is in flight. The module runs under
node with a stubbed DOM and a controllable ``fetch``.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
EVOLVE_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-evolve.js"

pytestmark = pytest.mark.skipif(
    shutil.which("node") is None, reason="node is required to run the frontend module"
)

_HARNESS = """
const fs = require('fs');
const els = {};
const el = (id) => ({
    id, innerHTML: id.endsWith('Btn') ? 'Label' : '', textContent: '', className: '',
    value: '', disabled: false,
    classList: { add() {}, remove() {}, toggle() {} },
    addEventListener() {},
});
const radios = [{ value: '0', disabled: false }, { value: '1', disabled: false }];
global.window = {};
global.document = {
    getElementById: (id) => (els[id] = els[id] || el(id)),
    querySelector: () => null,
    querySelectorAll: () => radios,
};
global.escapeHtml = (s) => String(s);
global.showNotification = () => {};
global.showConfirmDialog = async () => true;
global.crypto = { randomUUID: () => 'key' };
const calls = [];
let release;
global.fetch = (url) => {
    calls.push(url);
    return new Promise((resolve) => {
        release = (ok) => resolve({
            ok, json: async () => ({ run: { id: 'r', revision: 1, status: 'DONE' }, version: 2 }),
        });
    });
};
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const m = window.EvolveModule;
m._ctx = { domain_folder: 'f', version: '1' };
m._run = { id: 'r', revision: 1, parent_version: '1', proposal: {} };
m._renderProposal = () => {};
m._renderCoverage = () => {};
m._poll = async () => {};
const tick = () => new Promise((r) => setTimeout(r, 0));
const snap = (id) => ({ disabled: els[id].disabled, html: els[id].innerHTML });
(async () => {
    const out = {};
    __SCRIPT__
    process.stdout.write(JSON.stringify(out));
})();
"""


def _run(script: str) -> dict:
    code = _HARNESS.replace("__SOURCE__", json.dumps(str(EVOLVE_JS))).replace(
        "__SCRIPT__", script
    )
    done = subprocess.run(
        ["node", "-e", code], capture_output=True, text=True, timeout=30
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


@pytest.mark.unit
class TestBusyButtons:
    @pytest.mark.parametrize(
        "call,button",
        [
            ("m.propose('rule')", "evoProposeBtn"),
            ("m.propose('agent')", "evoProposeAgentBtn"),
            ("m.evaluate()", "evoEvaluateBtn"),
            ("m.accept()", "evoAcceptBtn"),
        ],
    )
    def test_button_shows_spinner_then_restores_label(self, call, button):
        out = _run(f"""
            const p = {call};
            await tick();
            out.during = snap('{button}');
            release(true);
            await p;
            out.after = snap('{button}');
            """)
        assert out["during"]["disabled"] is True
        assert "spinner-border spinner-border-sm" in out["during"]["html"]
        assert out["after"] == {"disabled": False, "html": "Label"}

    def test_button_is_restored_when_the_request_fails(self):
        out = _run("""
            const p = m.propose('rule');
            await tick();
            release(false);
            await p;
            out.after = snap('evoProposeBtn');
            """)
        assert out["after"] == {"disabled": False, "html": "Label"}

    def test_use_this_join_is_disabled_and_not_sent_twice(self):
        out = _run("""
            els['evoConfirmChoiceBtn'] = el('evoConfirmChoiceBtn');
            const first = m.select(1);
            const second = m.select(1);
            await tick();
            out.during = snap('evoConfirmChoiceBtn');
            out.radios_during = radios.map((r) => r.disabled);
            out.calls = calls.length;
            release(true);
            await first;
            await second;
            out.after = snap('evoConfirmChoiceBtn');
            out.radios_after = radios.map((r) => r.disabled);
            """)
        assert out["calls"] == 1
        assert out["during"]["disabled"] is True
        assert "spinner-border" in out["during"]["html"]
        assert out["radios_during"] == [True, True]
        assert out["after"] == {"disabled": False, "html": "Label"}
        assert out["radios_after"] == [False, False]

    def test_assistant_buttons_labelled_experimental_and_rule_is_default(self):
        template = (
            REPO_ROOT / "src/front/templates/partials/ontology/_ontology_evolve.html"
        ).read_text(encoding="utf-8")
        assert "Suggest intent (experimental)" in template
        assert "Ask the assistant (experimental)" in template
        assert (
            'id="evoSuggestBtn"' in template and 'id="evoProposeAgentBtn"' in template
        )
        # Deterministic Propose a fix posts source: 'rule'.
        out = _run("""
            const bodies = [];
            const origFetch = global.fetch;
            global.fetch = (url, opts) => {
                bodies.push(opts && opts.body ? JSON.parse(opts.body) : null);
                return origFetch(url, opts);
            };
            const p = m.propose('rule');
            await tick();
            release(true);
            await p;
            out.bodies = bodies;
            """)
        assert out["bodies"][0]["source"] == "rule"
