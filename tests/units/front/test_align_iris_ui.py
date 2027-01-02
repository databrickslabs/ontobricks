"""Studio General tab: the "Align IRIs on Base URI" action (source contracts)."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3] / "src/front"
TEMPLATE = (ROOT / "templates/partials/ontology/_ontology_information.html").read_text()
JS = (ROOT / "static/ontology/js/ontology-information.js").read_text()


def test_button_is_hidden_for_read_only_users():
    block = TEMPLATE.split('id="alignIrisBtn"')[0].rsplit("<div", 1)[1]
    assert "ontology-edit-btn" in block


def test_action_previews_then_confirms_then_applies_and_escapes_iris():
    assert JS.index("postAlignIris(true)") < JS.index("showConfirmDialog") < JS.index(
        "postAlignIris(false)"
    )
    assert "'/ontology/align-iris'" in JS
    assert "escapeHtml(from)" in JS and "escapeHtml(to)" in JS


def test_preview_counts_the_code_lists():
    assert "${preview.code_lists} code lists" in JS
