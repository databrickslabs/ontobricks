"""Visual spinner must not stick on "Loading mapping design...".

Three failure modes seen in 0.10.0:
1. Overlay CSS defaulted to display:flex, so a skipped init left it visible.
2. Mapping section change armed the spinner even for Prepare/List, then
   returned early when Visual was not active — overlay never cleared.
3. MappingStudioTabs._onShown('visual') only called init when MappingState was
   already initialized; opening Visual a moment too early left the spinner forever.

Visual is now a Prepare tab: only the tab ``shown`` handler arms the spinner.
"""

from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
DESIGN_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-design.js"
INIT_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-init.js"
VISUAL_HTML = REPO_ROOT / "src/front/templates/partials/mapping/_mapping_visual.html"
MAPPING_CSS = REPO_ROOT / "src/front/static/global/css/mapping.css"


def test_overlay_starts_hidden_in_markup():
    html = VISUAL_HTML.read_text(encoding="utf-8")
    idx = html.index('id="mappingDesignerLoading"')
    tag = html[idx : idx + 160]
    assert "display:none" in tag.replace(" ", "")


def test_overlay_css_defaults_to_none():
    css = MAPPING_CSS.read_text(encoding="utf-8")
    block = css[
        css.index(".mapping-designer-container .designer-loading-overlay") :
    ]
    block = block[: block.index("}")]
    assert "display: none" in block
    assert "display: flex" not in block


def test_section_change_never_arms_the_spinner():
    js = INIT_JS.read_text(encoding="utf-8")
    body = js[js.index("onSectionChange:") :]
    body = body[: body.index("window.MappingPageHooks")]
    # Arming belongs to the Visual tab's shown handler, never to a section switch.
    assert "showMappingDesignerLoading" not in body
    assert "MappingStudioTabs" not in js[js.index("_bootstrapMappingPage") :]


def test_visual_tab_show_owns_init_without_duplicate_spinner_arm():
    js = INIT_JS.read_text(encoding="utf-8")
    # No legacy spinner + tryInit path: the tab bar (domain-runs.js) drives the tab,
    # MappingStudioTabs._onShown('visual') is the single owner of init.
    assert "showMappingDesignerLoading(true)" not in js
    design = DESIGN_JS.read_text(encoding="utf-8")
    assert design.count("showMappingDesignerLoading(true)") >= 1
    assert design.count("initMappingDesigner();") >= 1


def test_visual_tab_shown_always_inits_even_before_mapping_state():
    js = DESIGN_JS.read_text(encoding="utf-8")
    on_shown = js[js.index("if (name === 'visual')") :]
    on_shown = on_shown[: on_shown.index("\n    },")]
    assert "MappingState.initialized)" not in on_shown
    assert "&& MappingState.initialized" not in on_shown
    assert "showMappingDesignerLoading(true)" in on_shown
    assert "initMappingDesigner()" in on_shown


def test_map_layout_fetch_is_abortable():
    js = DESIGN_JS.read_text(encoding="utf-8")
    body = re.search(r"async function loadMapLayout\(\)\s*\{(.*?)\n\}", js, re.DOTALL)
    assert body, "loadMapLayout missing"
    text = body.group(1)
    assert "AbortController" in text
    assert "abort()" in text
    assert "8000" in text


def test_init_finally_always_clears_overlay():
    js = DESIGN_JS.read_text(encoding="utf-8")
    # The silent drift re-init must still clear a stuck overlay.
    assert re.search(
        r"finally\s*\{[^}]*showMappingDesignerLoading\(false\)",
        js,
        re.DOTALL,
    )
    assert "else hide()" in js or "else hide();" in js
