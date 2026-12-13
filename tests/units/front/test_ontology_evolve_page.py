"""Ontology → Evolve page chrome: experimental badge, tabs and backend note.

The page title carries an "Experimental feature" badge, the working area and a
"How it works" tab sit in the standard card-integrated tabs (like Intelligence →
Patterns), and the "evaluation needs the Delta backend" message is a plain note
(no alert background) that explains what still works and what to do.
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
TEMPLATE = REPO_ROOT / "src/front/templates/partials/ontology/_ontology_evolve.html"
EVOLVE_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-evolve.js"
HOWTO_CSS = REPO_ROOT / "src/front/static/global/css/howto.css"
INTELLIGENCE_CSS = REPO_ROOT / "src/front/static/intelligence/css/intelligence.css"
BASE_HTML = REPO_ROOT / "src/front/templates/base.html"
PERMISSIONS_CSS = REPO_ROOT / "src/front/static/global/css/permissions.css"

pytestmark = pytest.mark.unit


def _html() -> str:
    return TEMPLATE.read_text(encoding="utf-8")


def test_title_carries_the_experimental_badge():
    html = _html()
    h4 = html[html.index("<h4") : html.index("</h4>")]
    assert "Evaluate" in h4
    assert "badge" in h4 and "Experimental feature" in h4


def test_standard_tabs_with_how_it_works():
    html = _html()
    assert 'class="nav nav-tabs ob-tabs nav-fill" id="evoTabs"' in html
    assert 'id="evoTabHowBtn"' in html and "How it works" in html
    assert 'id="evoPaneHow"' in html
    # The working area lives in the first pane, the guide in the second.
    main, how = html.index('id="evoPaneMain"'), html.index('id="evoPaneHow"')
    assert main < html.index('id="evoBody"') < how


def test_how_it_works_explains_the_five_steps():
    html = _html()
    how = html[html.index('id="evoPaneHow"') :]
    for step in (
        "Step 1: Ask a question",
        "Step 2: Check coverage",
        "Step 3: Review the proposed change",
        "Step 4: Prove it on a copy",
        "Step 5: Accept as a new draft version",
    ):
        assert step in how
    assert "howto-figure" in how and "howto-svg" in how


def test_backend_note_is_not_an_alert():
    html = _html()
    tag = html[
        html.index('id="evoBackendNote"') - 120 : html.index('id="evoBackendNote"')
    ]
    assert "alert" not in tag.split("<div")[-1]
    js = EVOLVE_JS.read_text(encoding="utf-8")
    assert "Coverage works on this graph backend" not in js


def test_howto_styles_are_shared_not_intelligence_only():
    assert ".howto-svg" in HOWTO_CSS.read_text(encoding="utf-8")
    assert ".howto-svg" not in INTELLIGENCE_CSS.read_text(encoding="utf-8")
    assert "global/css/howto.css" in BASE_HTML.read_text(encoding="utf-8")


@pytest.mark.skipif(shutil.which("node") is None, reason="node is required")
def test_backend_note_explains_what_works_and_what_to_do():
    script = f"""
        const fs = require('fs');
        global.window = {{}};
        global.document = {{ getElementById: () => ({{}}) }};
        global.escapeHtml = (s) => String(s);
        eval(fs.readFileSync({json.dumps(str(EVOLVE_JS))}, 'utf8'));
        const m = window.EvolveModule;
        console.log(JSON.stringify({{ named: m._backendNoteHtml('neo4j'), bare: m._backendNoteHtml('') }}));
    """
    done = subprocess.run(
        ["node", "-e", script], capture_output=True, text=True, timeout=30
    )
    assert done.returncode == 0, done.stderr
    out = json.loads(done.stdout)
    assert "not available on the neo4j graph backend" in out["named"]
    assert "not available on this graph backend" in out["bare"]
    for text in out.values():
        assert "check coverage and propose a fix" in text
        assert "Lakehouse (Delta)" in text
        assert not re.search(r"\balert\b", text)


def test_evolve_form_controls_stay_accessible_on_published_versions():
    """#evolve-section must stay interactive when body.read-only-version is set.

    Evaluate reads a parent version of any status (including PUBLISHED and
    IN-REVIEW) and never mutates it. Only Viewers stay locked out.
    """
    css = PERMISSIONS_CSS.read_text(encoding="utf-8")
    for tag in ("input", "textarea", "select"):
        match = re.search(
            rf"body:is\(\.read-only-version[^\n]+{tag}:not\([^;]+\)",
            css,
        )
        assert match is not None, f"missing read-only {tag} rule in permissions.css"
        assert ":not(#evolve-section *)" in match.group(0), (
            f"permissions.css must exempt #evolve-section {tag} elements on "
            "published / read-only versions"
        )
    assert "body.role-viewer #evolve-section :is(input, textarea, select)" in css
