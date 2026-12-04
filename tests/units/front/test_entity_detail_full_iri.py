"""Regression contract: entity detail headers show the full IRI, never a cut-in-the-middle one."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
ENTITY_DETAILS_JS = REPO_ROOT / "src/front/static/query/js/query-entity-details.js"
SIGMAGRAPH_JS = REPO_ROOT / "src/front/static/query/js/query-sigmagraph.js"
VISUALIZATION_CSS = REPO_ROOT / "src/front/static/query/css/query-visualization.css"


def test_truncate_uri_helper_is_gone():
    """The 25+22 character slicing made IRIs unreadable (``databric...e/Customer/...``)."""
    assert "truncateUri" not in ENTITY_DETAILS_JS.read_text(encoding="utf-8")
    assert "truncateUri" not in SIGMAGRAPH_JS.read_text(encoding="utf-8")


def test_entity_header_renders_the_full_iri():
    details = ENTITY_DETAILS_JS.read_text(encoding="utf-8")
    sigma = SIGMAGRAPH_JS.read_text(encoding="utf-8")

    assert '<small title="${escapeHtml(entity.id)}">${escapeHtml(entity.id)}</small>' in details
    assert (
        "'<small title=\"' + esc(entity.id) + '\">' + esc(entity.id) + '</small>'"
        in sigma
    )


def test_header_iri_wraps_instead_of_overflowing():
    css = VISUALIZATION_CSS.read_text(encoding="utf-8")
    block = css.split(".entity-detail-title small {", 1)[1].split("}", 1)[0]

    assert "word-break: break-all;" in block
