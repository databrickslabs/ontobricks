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


def test_owner_link_opens_the_pinned_version_through_the_resolve_route():
    builder = _menu_builder()
    assert "_sourceContextUrl(meta.entity.id, ownerDomain, ownerVersion)" in builder
    assert "ownerDomain + (ownerVersion ? ' v' + ownerVersion : '')" in builder


def test_source_context_url_carries_uri_domain_and_version():
    js = SIGMA_JS.read_text(encoding="utf-8")
    start = js.index("function _sourceContextUrl(")
    helper = js[start : js.index("\n    }\n", start)]
    assert "'/resolve?uri=' + encodeURIComponent(entityUri) + '&domain=' + encodeURIComponent(domainName)" in helper
    assert "url += '&version=' + encodeURIComponent(version)" in helper


def test_side_panel_shows_the_version_and_an_open_button():
    js = SIGMA_JS.read_text(encoding="utf-8")
    assert "var virtualVersion = (virtualSource && classInfo && classInfo.sourceVersion) || '';" in js
    assert "_sourceContextUrl(entity.id, virtualSource, virtualVersion)" in js
    assert "'<span class=\"detail-value\">' + (virtualVersion ? 'v' + esc(virtualVersion)" in js


def test_class_info_exposes_the_pinned_version():
    loaders = (REPO_ROOT / "src/front/static/query/js/query-loaders.js").read_text(encoding="utf-8")
    assert "sourceVersion: (cls.reference && cls.importedFrom && cls.importedFrom.version) || ''" in loaders


def test_click_handler_navigates_for_open_source_context():
    js = SIGMA_JS.read_text(encoding="utf-8")
    assert "} else if (action === 'bridge' || action === 'open-source-context') {" in js
    branch = js[js.index("action === 'open-source-context'") :]
    branch = branch[: branch.index("return;")]
    assert "window.location.href = url;" in branch
