"""Behavior contract: the review-step per-entity attribute selector
(issue #173 c, bullet 4) in ``ontology-wizard-review.js``.

Column-grounded candidates render their platform-resolved ``source_columns``
as toggles; unchecking a column posts an ``update`` op carrying
``excluded_source_columns`` so the noise columns are dropped before any
attribute LLM call. Ground truth (``source_columns``) is never mutated.

No JS test runner exists in this repository — like
``test_wizard_draft_update_queue.py`` this runs the real production JS in Node
via ``vm.runInContext``, stubbing only the DOM/global surface the module
touches.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
REVIEW_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-wizard-review.js"

pytestmark = pytest.mark.unit


def _read() -> str:
    return REVIEW_JS.read_text(encoding="utf-8")


def test_selector_wiring_contract():
    js = _read()
    # Renders the platform-resolved source columns and the exclusion list.
    assert "candidate.source_columns" in js
    assert "candidate.excluded_source_columns" in js
    assert "wizard-source-column-toggle" in js
    # Persists exclusions through the same queued update op (no new route).
    assert "excluded_source_columns: excluded" in js
    assert "op: 'update'" in js


def _run(script_body: str) -> list:
    harness = f"""
const fs = require('fs');
const vm = require('vm');

function makeEl(id) {{
    const classes = new Set();
    return {{
        id,
        classList: {{
            add(c) {{ classes.add(c); }},
            remove(c) {{ classes.delete(c); }},
            toggle(c, force) {{
                if (force === undefined) force = !classes.has(c);
                if (force) classes.add(c); else classes.delete(c);
                return force;
            }},
            contains(c) {{ return classes.has(c); }},
        }},
        dataset: {{}},
        _listeners: {{}},
        addEventListener(type, fn) {{ this._listeners[type] = fn; }},
        querySelectorAll: () => [],
        querySelector: () => null,
        setAttribute() {{}},
        removeAttribute() {{}},
        appendChild() {{}},
        set innerHTML(v) {{ this._innerHTML = v; }},
        get innerHTML() {{ return this._innerHTML || ''; }},
        textContent: '',
        value: '',
        disabled: false,
    }};
}}
const elements = {{}};
function getElementById(id) {{
    if (!elements[id]) elements[id] = makeEl(id);
    return elements[id];
}}

const context = {{
    console,
    setTimeout,
    clearTimeout,
    Promise,
    document: {{
        getElementById,
        querySelectorAll: () => [],
        querySelector: () => null,
    }},
    showNotification: () => {{}},
    showConfirmDialog: async () => true,
    window: {{}},
}};
context.window = context;

vm.createContext(context);
vm.runInContext(fs.readFileSync({json.dumps(str(REVIEW_JS))}, 'utf8'), context);

{script_body}
"""
    result = subprocess.run(
        ["node", "-e", harness],
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout)


def _grounded_draft() -> str:
    return json.dumps(
        {
            "draft_revision": 0,
            "id": "draft-1",
            "stage": "reviewing",
            "stale": False,
            "existing_anchors": [],
            "candidate_entities": [
                {
                    "id": "cand-1",
                    "canonical_label": "Customer",
                    "included": True,
                    "origin": "detected",
                    "source_columns": [
                        {"table": "t", "column": "customer_name", "type": "string"},
                        {"table": "t", "column": "customer_code", "type": "string"},
                    ],
                    "excluded_source_columns": [],
                }
            ],
        }
    )


def test_unchecking_a_column_posts_excluded_source_columns():
    script = f"""
const requestLog = [];
context.fetch = async (url, opts) => {{
    requestLog.push(JSON.parse(opts.body));
    return {{
        ok: true,
        status: 200,
        json: async () => ({{
            success: true,
            draft: {{ draft_revision: 1, existing_anchors: [], candidate_entities: [] }},
        }}),
    }};
}};
context.window.WizardReview.render(JSON.parse('{_grounded_draft()}'));

// The candidate card must render a toggle per source column.
const cardHtml = getElementById('wizardCandidatesList').innerHTML;
if (!cardHtml.includes('wizard-source-column-toggle')) {{
    throw new Error('source column toggles not rendered');
}}

// Simulate unchecking customer_code: the delegated change handler reads the
// checkbox states from the column list and posts the exclusion list.
const boxName = {{ checked: true, dataset: {{ column: 'customer_name' }} }};
const boxCode = {{ checked: false, dataset: {{ column: 'customer_code' }} }};
const fakeList = {{
    dataset: {{ entityId: 'cand-1' }},
    querySelectorAll: () => [boxName, boxCode],
}};
const fakeTarget = {{
    classList: {{ contains: (c) => c === 'wizard-source-column-toggle' }},
    closest: (sel) => (sel === '.wizard-source-columns-list' ? fakeList : null),
}};
const reviewRoot = getElementById('wizardReviewPane');
reviewRoot._listeners.change({{ target: fakeTarget }});

setTimeout(() => process.stdout.write(JSON.stringify(requestLog)), 50);
"""
    log = _run(script)
    assert len(log) == 1
    assert log[0]["op"] == "update"
    assert log[0]["entity_id"] == "cand-1"
    assert log[0]["updates"] == {"excluded_source_columns": ["customer_code"]}


def test_selector_not_rendered_for_ungrounded_candidate():
    script = f"""
const draft = JSON.parse('{_grounded_draft()}');
draft.candidate_entities[0].source_columns = [];
context.window.WizardReview.render(draft);
const cardHtml = getElementById('wizardCandidatesList').innerHTML;
process.stdout.write(JSON.stringify([cardHtml.includes('wizard-source-column-toggle')]));
"""
    assert _run(script) == [False]
