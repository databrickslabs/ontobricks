"""Contracts for the Explorer node menu entry that opens a virtual entity's owning context."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
SIGMA_JS = REPO_ROOT / "src/front/static/query/js/query-sigmagraph.js"


def _menu_builder() -> str:
    js = SIGMA_JS.read_text(encoding="utf-8")
    start = js.index("function _showNodeContextMenu(")
    return js[start : js.index("function _placeContextMenu(", start)]


def test_menu_offers_open_in_owner_for_virtual_entities_only():
    builder = _menu_builder()
    assert "meta.entity.virtual && meta.classInfo && meta.classInfo.sourceDomain" in builder
    assert "data-sg-node-action=\"open-source-context\"" in builder
    assert "'<i class=\"bi bi-box-arrow-up-right\"></i> Open in '" in builder


def test_owner_link_uses_the_resolve_route_with_uri_and_domain():
    builder = _menu_builder()
    assert "'/resolve?uri=' + encodeURIComponent(meta.entity.id) + '&domain=' + encodeURIComponent(ownerDomain)" in builder


def test_click_handler_navigates_for_open_source_context():
    js = SIGMA_JS.read_text(encoding="utf-8")
    assert "} else if (action === 'bridge' || action === 'open-source-context') {" in js
    branch = js[js.index("action === 'open-source-context'") :]
    branch = branch[: branch.index("return;")]
    assert "window.location.href = url;" in branch
