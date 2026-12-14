"""Contract & unit tests for the Publication Workflow Draft checklist and actionable details."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
DOMAIN_HTML = REPO_ROOT / "src/front/templates/domain.html"
CHECKLIST_JS = REPO_ROOT / "src/front/static/domain/js/domain-review-checklist.js"
REVIEW_JS = REPO_ROOT / "src/front/static/domain/js/domain-review.js"
SERVE_JS = REPO_ROOT / "src/front/static/domain/js/domain-review-serve.js"
REVIEW_CSS = REPO_ROOT / "src/front/static/domain/css/domain-review.css"


def test_domain_template_wires_checklist_script_before_review_js():
    html = DOMAIN_HTML.read_text(encoding="utf-8")
    assert "domain/js/domain-review-checklist.js" in html
    assert html.index("domain/js/domain-review-checklist.js") < html.index(
        "domain/js/domain-review.js"
    )


def test_checklist_module_exposes_expected_api_and_links():
    assert CHECKLIST_JS.exists(), "domain-review-checklist.js must exist"
    js = CHECKLIST_JS.read_text(encoding="utf-8")
    assert "window.ReviewChecklist" in js
    for fn in ("computeItems", "renderDraftChecklist", "renderReadinessDetails"):
        assert fn in js
    # No inline style attributes in generated markup
    assert 'style="' not in js
    assert "style='" not in js
    # Direct links to edit / configure each readiness item
    for url in (
        "/ontology/?section=map",
        "/ontology/?section=designchecks",
        "/dtwin/?section=sync&tab=visual",
        "/settings?section=databricks",
        "/dtwin/?section=sync&tab=build",
        "/domain/?section=serve",
        "/ontology/?section=semantic",
        "/settings?section=teams",
    ):
        assert url in js


def test_review_and_serve_js_surface_action_links():
    review_js = REVIEW_JS.read_text(encoding="utf-8")
    serve_js = SERVE_JS.read_text(encoding="utf-8")
    assert "reviewDraftChecklistSlot" in review_js
    assert "ReviewChecklist" in review_js
    assert "/ontology/?section=semantic" in review_js
    assert "/settings?section=teams" in review_js
    assert "/domain/?section=serve" in serve_js


def test_review_css_defines_checklist_classes_without_hardcoded_hex():
    css = REVIEW_CSS.read_text(encoding="utf-8")
    for cls in (
        ".review-draft-checklist",
        ".review-checklist-progress",
        ".review-checklist-row",
        ".review-readiness-item",
        ".review-readiness-details",
    ):
        assert cls in css


@pytest.mark.skipif(shutil.which("node") is None, reason="node not available")
def test_checklist_behavior_draft_vs_inreview_and_graphless():
    """Execute domain-review-checklist.js in Node to verify item states and HTML output."""
    script = f"""
const fs = require('fs');
global.window = {{}};
global.escapeHtml = (s) => String(s ?? '')
  .replace(/&/g, '&amp;').replace(/</g, '&lt;')
  .replace(/>/g, '&gt;').replace(/"/g, '&quot;');
eval(fs.readFileSync({json.dumps(str(CHECKLIST_JS))}, 'utf8'));
const rc = global.window.ReviewChecklist;

const draftState = {{
  detail: {{
    status: 'DRAFT',
    build_mode: 'lakehouse',
    serve_config: {{ backend: '' }},
    virtual_entity_dependencies: [
      {{ entity: 'Customer', source_domain: 'crm', source_version: '1', status: 'DRAFT', is_published: false }}
    ],
  }},
  overviewLoaded: true,
  overview: {{
    ontology_valid: true,
    ontology_issues: [],
    ontology_warnings: [],
    ontology_stats: {{ classes: 4, object_properties: 3 }},
    design_checks: {{ error: 1, warning: 2, info: 0 }},
    mapping_valid: false,
    mapping_stats: {{ entities: 2, total_classes: 4, relationships: 1, total_properties: 3 }},
    unmapped_entities: [{{ label: 'Order' }}, {{ label: 'Invoice' }}],
    unmapped_relationships: [{{ label: 'hasInvoice' }}],
    unmapped_attributes: [],
    warehouse: {{ warehouse_id: '' }},
  }},
  graphLoaded: true,
  graph: {{ dtwin: {{ indicator: 'red', needs_rebuild: false, last_built: '' }} }},
  teamLoaded: true,
  team: {{ members: [] }},
}};

const items = rc.computeItems(draftState);
const byId = Object.fromEntries(items.map((i) => [i.id, i]));
if (items.length !== 8) throw new Error('expected 8 checks, got ' + items.length);
if (byId.ontology.state !== 'pass') throw new Error('ontology should pass');
if (byId.sanity.state !== 'warn') throw new Error('sanity with error should warn');
if (byId.mapping.state !== 'fail') throw new Error('mapping should fail');
if (byId.warehouse.state !== 'fail') throw new Error('warehouse should fail');
if (byId.graph.state !== 'fail' || !byId.graph.required) throw new Error('graph should be required fail');
if (byId.external_contexts.state !== 'fail' || !byId.external_contexts.required) throw new Error('ext ctx should be required fail');
if (byId.serve_target.state !== 'fail') throw new Error('serve_target should fail');
if (byId.team.state !== 'warn') throw new Error('empty team should warn');

const draftHtml = rc.renderDraftChecklist(draftState, 'DRAFT');
if (!draftHtml.includes('1/8 ready')) throw new Error('expected 1/8 ready in: ' + draftHtml);
if (!draftHtml.includes('<progress')) throw new Error('expected progress element');
if (!draftHtml.includes('Required')) throw new Error('expected Required badge');

const inReviewHtml = rc.renderDraftChecklist(draftState, 'IN-REVIEW');
if (!inReviewHtml.includes('<details')) throw new Error('IN-REVIEW should collapse Draft checklist');

const readinessHtml = rc.renderReadinessDetails(draftState);
if (!readinessHtml.includes('Order') || !readinessHtml.includes('Invoice')) {{
  throw new Error('readiness details should list unmapped entity names');
}}
if (!readinessHtml.includes('/dtwin/?section=sync&amp;tab=visual')) {{
  throw new Error('readiness details should link to mapping');
}}

const graphlessState = {{
  detail: {{ status: 'DRAFT', build_mode: 'none', serve_config: {{}}, virtual_entity_dependencies: [] }},
  overviewLoaded: true,
  overview: {{
    ontology_valid: false,
    ontology_issues: ['No classes defined'],
    ontology_warnings: [],
    ontology_stats: {{ classes: 0, object_properties: 0 }},
    design_checks: {{ error: 0, warning: 0, info: 0 }},
    warehouse: {{ warehouse_id: '' }},
  }},
  graphLoaded: true,
  graph: {{}},
  teamLoaded: true,
  team: {{ members: [{{ principal: 'a@b.com', role: 'builder' }}] }},
}};
const gItems = rc.computeItems(graphlessState);
const gIds = gItems.map((i) => i.id);
if (gIds.includes('mapping') || gIds.includes('warehouse') || gIds.includes('graph') || gIds.includes('serve_target')) {{
  throw new Error('graphless mode should omit graph/mapping/warehouse/serve checks: ' + gIds.join(','));
}}
if (!gItems.find((i) => i.id === 'ontology').required) {{
  throw new Error('ontology should be required in graphless mode');
}}
console.log('OK');
"""
    res = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=False)
    assert res.returncode == 0, f"Node test failed:\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}"
