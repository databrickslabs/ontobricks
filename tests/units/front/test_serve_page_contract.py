"""Context Backend page: menu entry, section wiring and the Prepare split."""

import json
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
MENU = ROOT / "src/front/config/menu_config.json"
DOMAIN_HTML = ROOT / "src/front/templates/domain.html"
SERVE_HTML = ROOT / "src/front/templates/partials/domain/_domain_serve.html"
SERVE_JS = ROOT / "src/front/static/domain/js/domain-serve.js"
INFO_HTML = ROOT / "src/front/templates/partials/domain/_domain_information.html"
BUILD_HTML = ROOT / "src/front/templates/partials/dtwin/_query_build.html"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _domain_items() -> list[dict]:
    menus = {m["id"]: m for m in json.loads(_read(MENU))["menus"]}
    return [i for g in menus["domain"]["groups"] for i in g["items"]]


def test_the_domain_menu_has_a_serve_entry():
    assert "serve" in {i["id"] for i in _domain_items()}


def test_the_serve_section_includes_its_partial_and_script():
    html = _read(DOMAIN_HTML)
    assert 'id="serve-section" class="sidebar-section"' in html
    assert 'partials/domain/_domain_serve.html' in html
    assert "domain/js/domain-serve.js" in html


def test_the_backend_controls_moved_out_of_the_identity_tab():
    serve = _read(SERVE_HTML)
    info = _read(INFO_HTML)
    for element_id in ("domainGraphBackend", "domainGraphCacheEnabled"):
        assert f'id="{element_id}"' in serve
        assert f'id="{element_id}"' not in info


def test_the_serve_page_loads_the_serve_state_and_offers_refresh():
    html = _read(SERVE_HTML)
    js = _read(SERVE_JS)
    assert 'id="btnServePageRefresh"' in html
    assert 'id="serveStateBadge"' in html
    assert "/review/" in js


def test_the_prepare_page_has_no_cache_or_backend_controls():
    html = _read(BUILD_HTML)
    assert "Prepare" in html
    assert "domainGraphBackend" not in html
    assert "domainGraphCacheEnabled" not in html
    assert "buildPaneCache" not in html


def test_the_context_backend_page_is_named_and_iconed_as_such():
    entry = next(i for i in _domain_items() if i["id"] == "serve")
    assert entry["label"] == "Context Backend"
    assert entry["icon"] == "bi-hdd-rack"
    assert '<i class="bi bi-hdd-rack me-2"></i>Context Backend</h4>' in _read(SERVE_HTML)
