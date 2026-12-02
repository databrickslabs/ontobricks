"""Ontology → Evolve renders backend and assistant text without injecting HTML.

Rationales, labels, citations, join text, reasons and errors can come from
an LLM or from the catalog. Each render method of ``EvolveModule`` runs
under node with every string field set to an HTML payload; no rendered
fragment may contain a live tag.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
EVOLVE_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-evolve.js"
UTILS_JS = REPO_ROOT / "src/front/static/global/js/utils.js"

pytestmark = pytest.mark.skipif(
    shutil.which("node") is None, reason="node is required to run the frontend module"
)

P = "\"'><img src=x onerror=alert(1)>"

_HARNESS = """
const fs = require('fs');
const utils = fs.readFileSync(__UTILS__, 'utf8');
const start = utils.indexOf('const _HTML_ESCAPES');
const end = utils.indexOf('function escapeAttr');
eval(utils.slice(start, end));
const els = {};
const el = () => ({
    innerHTML: '', textContent: '', className: '', value: '',
    classList: { add() {}, remove() {}, toggle() {} },
    addEventListener() {},
});
global.window = {};
global.document = {
    getElementById: (id) => (els[id] = els[id] || el()),
    querySelector: () => null,
};
eval(fs.readFileSync(__SOURCE__, 'utf8'));
const m = window.EvolveModule;
const args = __ARGS__;
m._run = { id: args.p, parent_version: args.p };
m._caps = { assistant: true };
m[args.method](args.payload);
process.stdout.write(JSON.stringify(Object.fromEntries(
    Object.entries(els).map(([k, v]) => [k, v.innerHTML]))));
"""


def _render(method: str, payload) -> dict:
    script = (
        _HARNESS.replace("__SOURCE__", json.dumps(str(EVOLVE_JS)))
        .replace("__UTILS__", json.dumps(str(UTILS_JS)))
        .replace("__ARGS__", json.dumps({"method": method, "payload": payload, "p": P}))
    )
    done = subprocess.run(
        ["node", "-e", script], capture_output=True, text=True, timeout=30
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def _assert_inert(html_by_id: dict) -> None:
    rendered = {k: v for k, v in html_by_id.items() if v}
    assert rendered, "nothing was rendered"
    for element_id, html in rendered.items():
        assert "<img" not in html, f"{element_id} injects HTML: {html}"
        assert "&lt;img" in html or P not in html, element_id


_CITATIONS = [{"quote": P, "title": P, "page": P}]


def test_suggestion_is_escaped():
    _assert_inert(
        _render(
            "_renderSuggestion",
            {
                "agent": {
                    "model": P,
                    "context_pages": {
                        "pages": [P],
                        "skipped": [{"name": P, "reason": P}],
                    },
                    "dropped_citations": P,
                },
                "ambiguities": [P],
                "notes": [P + ":" + P],
                "citations": _CITATIONS,
            },
        )
    )


@pytest.mark.parametrize(
    "gap",
    [
        {"kind": "relationship", "source": P, "target": P},
        {"kind": "mapping", "property": P},
        {"kind": "class", "name": P},
        {"kind": P, "detail": P},
    ],
)
def test_coverage_is_escaped(gap):
    candidate = {
        "source_table": P,
        "source_column": P,
        "target_table": P,
        "target_column": P,
        "evidence": [P],
        "data_valid": False,
        "reasons": [P],
    }
    _assert_inert(
        _render(
            "_renderCoverage",
            {
                "ready": False,
                "obligations": [{"key": P, "state": P, "reason": P}],
                "gap": gap,
                "join": {"candidates": [candidate], "chosen": candidate},
                "decision_hint": "PROPOSE",
            },
        )
    )


def test_proposal_is_escaped():
    alternative = {
        "operations": [
            {
                "op": "add_relationship",
                "target": {"name": P},
                "params": {"domain": P, "range": P, "description": P},
            },
            {
                "op": "set_relationship_mapping",
                "target": {"name": P},
                "params": {
                    "sql_query": P,
                    "source_id_column": P,
                    "target_id_column": P,
                },
            },
        ],
        "join": P,
        "citations": _CITATIONS,
        "rationale": P,
    }
    _assert_inert(
        _render(
            "_renderProposal",
            {
                "alternatives": [alternative, alternative],
                "selected": 0,
                "needs_choice": True,
                "choice_confirmed": False,
                "source": "agent",
                "agent": {
                    "context_pages": {"skipped": [{"name": P, "reason": P}]},
                },
                "validation": {
                    "passed": True,
                    "checks": [{"name": P, "status": P, "reason": P}],
                },
            },
        )
    )


def test_evaluation_is_escaped():
    _assert_inert(
        _render(
            "_renderEvaluation",
            {
                "decision": P,
                "questions": [
                    {
                        "question_id": P,
                        "role": P,
                        "outcome": P,
                        "expected_ids": [P],
                        "parent": {"status": "answered", "ids": [P]},
                        "candidate": {
                            "status": "answered",
                            "ids": [P],
                            "truncated": True,
                        },
                    }
                ],
                "reasons": [P],
                "unpinned_sources": [P],
                "error": P,
            },
        )
    )
