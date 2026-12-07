"""Contract tests for the Publication Workflow Serve card (backend icon + planned objects)."""

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
SERVE_JS = (ROOT / "src/front/static/domain/js/domain-review-serve.js").read_text(encoding="utf-8")
SERVE_PAGE = (ROOT / "src/front/templates/partials/domain/_domain_serve.html").read_text(encoding="utf-8")
COMPONENTS_CSS = (ROOT / "src/front/static/global/css/components.css").read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "backend,brand",
    [("lakehouse", "lakehouse"), ("lakebase", "postgresql"), ("neo4j", "neo4j")],
)
def test_target_uses_the_same_brand_icon_as_the_serve_page(backend, brand):
    assert re.search(rf"{backend}: \{{ label: '\w+', brand: '{brand}' \}}", SERVE_JS)
    # The mark exists in the shared CSS and on the Context → Serve backend cards.
    assert f".ob-icon-{brand}" in COMPONENTS_CSS
    assert f"ob-icon-{brand}" in SERVE_PAGE


def test_card_renders_the_brand_mark_not_a_generic_bootstrap_icon():
    assert "ob-brand-icon ob-icon-' + t.brand" in SERVE_JS
    assert "icon: 'bricks'" not in SERVE_JS


def test_card_lists_the_objects_the_serve_creates():
    assert "/dtwin/serve/plan" in SERVE_JS
    assert 'id="reviewServePlanSlot"' in SERVE_JS
    assert "Objects to be created" in SERVE_JS
    assert "Objects created by this Serve" in SERVE_JS
    # Every kind the plan can return has an icon.
    for kind in ("table", "view", "sync", "graph"):
        assert f"{kind}: '" in SERVE_JS
    # A failed plan hides the list only, never the card.
    assert "slot.innerHTML = ''" in SERVE_JS
