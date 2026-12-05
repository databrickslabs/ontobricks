"""Contracts for Explorer Search match-type defaults."""

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[3]
SIGMA_HTML = REPO_ROOT / "src/front/templates/partials/dtwin/_query_sigmagraph.html"
SIGMA_JS = REPO_ROOT / "src/front/static/query/js/query-sigmagraph.js"
REASONING_JS = REPO_ROOT / "src/front/static/query/js/query-reasoning.js"


def test_html_defaults_match_to_contains() -> None:
    html = SIGMA_HTML.read_text(encoding="utf-8")
    assert 'id="sgFilterMatchType"' in html
    assert '<option value="contains" selected>Contains</option>' in html
    assert '<option value="starts">Starts with</option>' in html
    assert '<option value="starts" selected>' not in html


def test_search_fallback_is_contains() -> None:
    js = SIGMA_JS.read_text(encoding="utf-8")
    assert "?.value || 'contains'" in js
    assert "?.value || 'starts'" not in js


def test_programmatic_local_name_search_keeps_contains() -> None:
    sigma = SIGMA_JS.read_text(encoding="utf-8")
    assert "isFullUri ? 'exact' : 'contains'" in sigma
    reasoning = REASONING_JS.read_text(encoding="utf-8")
    assert "matchSel.value = 'contains'" in reasoning
