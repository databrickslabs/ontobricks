"""SPARQL playground results grid: Grid.js is lazy-loaded from a pinned CDN build."""

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
EXECUTE_JS = REPO_ROOT / "src/front/static/query/js/query-execute.js"

pytestmark = pytest.mark.unit


def _source() -> str:
    return EXECUTE_JS.read_text(encoding="utf-8")


def test_gridjs_is_pinned_to_a_cdn_build():
    js = _source()
    assert 'GRIDJS_BASE = "https://cdn.jsdelivr.net/npm/gridjs@6.2.0/dist/"' in js


def test_gridjs_loader_adds_theme_and_script_once():
    js = _source()
    start = js.find("function loadGridJs(")
    assert start != -1, "loadGridJs not found"
    body = js[start: js.find("function displayResults(", start)]
    assert "gridjsLoad" in body and "if (!gridjsLoad)" in body
    assert 'GRIDJS_BASE + "theme/mermaid.min.css"' in body
    assert 'GRIDJS_BASE + "gridjs.umd.js"' in body


def test_display_results_rerenders_with_grid_once_loaded():
    js = _source()
    start = js.find("function displayResults(")
    body = js[start: js.find("\n    function ", start + 1)]
    assert "loadGridJs()" in body
    # Re-render only when the global is really there, so a failed load cannot loop.
    assert re.search(r"typeof gridjs !== \"undefined\" && gridjs\.Grid", body)
    # The plain table is still the immediate fallback.
    assert "renderFallbackTable(rows, columns, formatCell, container)" in body
