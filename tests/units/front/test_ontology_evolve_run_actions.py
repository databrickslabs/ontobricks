"""Ontology → Evolve run actions: Cancel, Clean up and Delete run.

``POST /evolution/runs/{id}/cancel``, ``POST .../cleanup`` and
``DELETE /evolution/runs/{id}`` existed without any button. The module runs
under node with a stubbed DOM and a scripted ``fetch``; the tests check which
requests go out, that the button shows a spinner while it works, and that the
page forgets a deleted run.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
EVOLVE_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-evolve.js"

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(
        shutil.which("node") is None, reason="node is required to run the frontend module"
    ),
]

_HARNESS = """
const fs = require('fs');
const els = {};
const el = (id) => {
    const hidden = new Set(id.startsWith('evo') && !id.endsWith('Btn') ? [] : ['d-none']);
    return {
        id, innerHTML: id.endsWith('Btn') ? 'Label' : '', textContent: '', value: '',
        disabled: false, className: '',
        classList: {
            add: (c) => hidden.add(c), remove: (c) => hidden.delete(c),
            toggle(c, on) { (on === undefined ? !hidden.has(c) : on) ? hidden.add(c) : hidden.delete(c); },
            contains: (c) => hidden.has(c),
        },
        addEventListener() {},
    };
};
global.window = {};
global.document = {
    getElementById: (id) => (els[id] = els[id] || el(id)),
    querySelector: () => null,
    querySelectorAll: () => [],
};
global.escapeHtml = (s) => String(s);
const notes = [];
global.showNotification = (msg, kind) => notes.push([kind, msg]);
let confirmAnswer = true;
global.showConfirmDialog = async () => confirmAnswer;
global.showDeleteConfirm = async () => confirmAnswer;
const calls = [];
let script = {};
global.fetch = async (url, opts) => {
    const method = (opts && opts.method) || 'GET';
    calls.push(method + ' ' + url);
    const answer = script[method + ' ' + url.split('?')[0]] || {};
    return { ok: answer.ok !== false, json: async () => answer.body || {} };
};
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const m = window.EvolveModule;
m._ctx = { domain_folder: 'f', version: '1' };
const hidden = (id) => els[id].classList.contains('d-none');
const tick = () => new Promise((r) => setTimeout(r, 0));
(async () => {
    const out = {};
    __SCRIPT__
    out.calls = calls;
    out.notes = notes;
    process.stdout.write(JSON.stringify(out));
})();
"""


def _run(script: str) -> dict:
    code = _HARNESS.replace("__SOURCE__", json.dumps(str(EVOLVE_JS))).replace(
        "__SCRIPT__", script
    )
    done = subprocess.run(["node", "-e", code], capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


_RUN = "{ id: 'r1', revision: 3, status: 'EVALUATED', manifest: { builds: [{ data_table: 't' }] } }"


class TestRunActionButtons:
    def test_buttons_follow_the_state_of_the_run(self):
        out = _run(
            f"""
            m._run = {_RUN};
            m._syncRunActions();
            out.evaluated = [hidden('evoRunActions'), hidden('evoCleanupBtn'), hidden('evoDeleteBtn')];
            m._run = {{ id: 'r1', revision: 1, status: 'ACCEPTED', manifest: {{}} }};
            m._syncRunActions();
            out.accepted = [hidden('evoRunActions'), hidden('evoCleanupBtn'), hidden('evoDeleteBtn')];
            m._run = {{ id: 'r1', revision: 1, status: 'RUNNING', manifest: {{ builds: [1] }} }};
            m._syncRunActions();
            out.running = [els.evoCleanupBtn.disabled, els.evoDeleteBtn.disabled];
            m._run = {{ id: 'r1', revision: 1, status: 'CLEANUP_FAILED', error: 'denied', manifest: {{ relations_left: ['t'] }} }};
            m._syncRunActions();
            out.failed = [hidden('evoRunError'), els.evoRunError.textContent];
            m._run = null;
            m._syncRunActions();
            out.none = hidden('evoRunActions');
            """
        )
        # [actions hidden, clean up hidden, delete hidden]
        assert out["evaluated"] == [False, False, False]
        # An accepted run keeps its record (review link); no relations left to drop.
        assert out["accepted"] == [False, True, True]
        assert out["running"] == [True, True]
        assert out["failed"][0] is False and "denied" in out["failed"][1]
        assert out["none"] is True


class TestCancel:
    def test_cancel_reads_the_fresh_revision_then_stays_busy(self):
        out = _run(
            """
            m._run = { id: 'r1', revision: 3, status: 'RUNNING', manifest: {} };
            script = {
                'GET /evolution/runs/r1': { body: { run: { id: 'r1', revision: 5, status: 'RUNNING', manifest: {} } } },
                'POST /evolution/runs/r1/cancel': { body: { run: { id: 'r1', revision: 6, status: 'RUNNING', manifest: {} } } },
            };
            await m.cancel();
            out.btn = { disabled: els.evoCancelBtn.disabled, html: els.evoCancelBtn.innerHTML };
            out.revision = m._run.revision;
            """
        )
        assert out["calls"][0].startswith("GET /evolution/runs/r1?domain=f")
        assert out["calls"][1] == "POST /evolution/runs/r1/cancel"
        assert out["btn"]["disabled"] is True
        assert "spinner-border" in out["btn"]["html"]
        assert out["revision"] == 6

    def test_cancel_failure_restores_the_button(self):
        out = _run(
            """
            m._run = { id: 'r1', revision: 3, status: 'RUNNING', manifest: {} };
            script = { 'POST /evolution/runs/r1/cancel': { ok: false, body: { message: 'boom' } } };
            await m.cancel();
            out.btn = { disabled: els.evoCancelBtn.disabled, html: els.evoCancelBtn.innerHTML };
            """
        )
        assert out["btn"] == {"disabled": False, "html": "Label"}
        assert out["notes"][-1][0] == "danger"

    def test_cancel_is_ignored_when_nothing_is_running(self):
        out = _run("m._run = { id: 'r1', status: 'EVALUATED' }; await m.cancel();")
        assert out["calls"] == []


class TestCleanup:
    def test_cleanup_asks_first_then_posts_and_refreshes(self):
        out = _run(
            f"""
            m._run = {_RUN};
            script = {{
                'POST /evolution/runs/r1/cleanup': {{ body: {{ dropped: ['a', 'b'], relations_left: [] }} }},
                'GET /evolution/runs/r1': {{ body: {{ run: {{ id: 'r1', revision: 4, status: 'EVALUATED', manifest: {{}} }} }} }},
            }};
            await m.cleanup();
            out.revision = m._run.revision;
            out.btn = {{ disabled: els.evoCleanupBtn.disabled, html: els.evoCleanupBtn.innerHTML }};
            out.cleanup_hidden = hidden('evoCleanupBtn');
            """
        )
        assert out["calls"][0] == "POST /evolution/runs/r1/cleanup"
        assert out["revision"] == 4
        assert out["btn"] == {"disabled": False, "html": "Label"}
        assert out["cleanup_hidden"] is True  # nothing left to drop
        assert out["notes"][-1][0] == "success"

    def test_declined_confirmation_sends_nothing(self):
        out = _run(f"m._run = {_RUN}; confirmAnswer = false; await m.cleanup();")
        assert out["calls"] == []

    def test_leftovers_are_reported_as_a_warning(self):
        out = _run(
            f"""
            m._run = {_RUN};
            script = {{ 'POST /evolution/runs/r1/cleanup': {{ body: {{ dropped: [], relations_left: ['t'] }} }} }};
            await m.cleanup();
            """
        )
        assert out["notes"][0][0] == "warning"


class TestDeleteRun:
    def test_deleted_run_is_forgotten(self):
        out = _run(
            f"""
            m._run = {_RUN};
            els.evoCoverageCard = undefined;
            script = {{ 'DELETE /evolution/runs/r1': {{ body: {{ deleted: true, dropped: ['a'] }} }} }};
            await m.deleteRun();
            out.run = m._run;
            out.cards = ['evoCoverageCard', 'evoProposalCard', 'evoEvaluationCard'].map(hidden);
            out.actions_hidden = hidden('evoRunActions');
            out.btn = {{ disabled: els.evoDeleteBtn.disabled, html: els.evoDeleteBtn.innerHTML }};
            """
        )
        assert out["calls"] == ["DELETE /evolution/runs/r1?domain=f"]
        assert out["run"] is None
        assert out["cards"] == [True, True, True]
        assert out["actions_hidden"] is True
        assert out["btn"] == {"disabled": False, "html": "Label"}

    def test_run_is_kept_when_graphs_could_not_be_dropped(self):
        out = _run(
            f"""
            m._run = {_RUN};
            script = {{ 'DELETE /evolution/runs/r1': {{ body: {{
                deleted: false, relations_left: ['t'],
                run: {{ id: 'r1', revision: 9, status: 'CLEANUP_FAILED', error: 'denied', manifest: {{ relations_left: ['t'] }} }},
            }} }} }};
            await m.deleteRun();
            out.revision = m._run.revision;
            out.error_hidden = hidden('evoRunError');
            """
        )
        assert out["revision"] == 9
        assert out["error_hidden"] is False
        assert out["notes"][0][0] == "warning"

    def test_declined_confirmation_sends_nothing(self):
        out = _run(f"m._run = {_RUN}; confirmAnswer = false; await m.deleteRun();")
        assert out["calls"] == []
