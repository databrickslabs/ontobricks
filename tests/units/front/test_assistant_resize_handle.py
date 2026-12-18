"""Contract: Studio AI Assistant left pane is horizontally resizable (width only)."""

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
MAP_HTML = REPO_ROOT / "src/front/templates/partials/ontology/_ontology_map.html"
ASSISTANT_CSS = REPO_ROOT / "src/front/static/ontology/css/ontology-assistant.css"
ASSISTANT_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-assistant.js"


def _block(css: str, selector: str) -> str:
    match = re.search(re.escape(selector) + r"\s*\{([^}]*)\}", css)
    assert match, f"Missing CSS block for {selector}"
    return match.group(1)


def _declaration(block: str, prop: str) -> str:
    match = re.search(rf"(?<![a-z-]){re.escape(prop)}\s*:\s*([^;]+);", block)
    return match.group(1).strip() if match else ""


def test_assistant_pane_markup_has_vertical_resize_handle():
    html = MAP_HTML.read_text(encoding="utf-8")
    assert 'id="assistantPopupResizeHandle"' in html
    assert 'class="assistant-popup-resize-handle"' in html
    assert 'aria-orientation="vertical"' in html


def test_assistant_pane_resize_handle_css_is_width_only():
    css = ASSISTANT_CSS.read_text(encoding="utf-8")
    pane = _block(css, ".assistant-popup")
    assert _declaration(pane, "min-width") == "280px"

    handle = _block(css, ".assistant-popup-resize-handle")
    assert _declaration(handle, "cursor") == "col-resize"
    assert _declaration(handle, "right") == "0"
    assert _declaration(handle, "top") == "0"
    assert _declaration(handle, "bottom") == "0"


def test_assistant_js_wires_horizontal_resize():
    js = ASSISTANT_JS.read_text(encoding="utf-8")
    assert "function initResize(" in js
    assert "initResize(popupEl())" in js
    assert "popup.style.width = clampedWidth + 'px'" in js
    assert "popup.style.height" not in js
