"""Top bar: a Context open action sits beside Close.

The Open button opens the Contexts popup (Home ``?section=domains``) with no
save/discard prompt. Close keeps its behaviour and stays in the top bar.
"""

import json
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
BASE_HTML = REPO_ROOT / "src/front/templates/base.html"
MENU_CONFIG = REPO_ROOT / "src/front/config/menu_config.json"
NAVBAR_JS = REPO_ROOT / "src/front/static/global/js/navbar.js"
BASE_UI_HANDLERS = REPO_ROOT / "src/front/static/global/js/base-ui-handlers.js"
MAIN_CSS = REPO_ROOT / "src/front/static/global/css/main.css"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _tag(html: str, marker: str) -> str:
    # Jinja fills action/id from menu_config.json, so match the template bindings.
    match = re.search(rf'<a\b[^>]*{marker}[^>]*>', html, flags=re.DOTALL)
    assert match, f"Missing top-bar tag for {marker}"
    return match.group(0)


def _domain_navbar_actions() -> list[dict]:
    menu = json.loads(_read(MENU_CONFIG))
    domain = next(m for m in menu["menus"] if m["id"] == "domain")
    return domain["navbar_actions"]


def test_top_bar_renders_open_context_action():
    html = _read(BASE_HTML)
    tag = _tag(html, "ob-subnav-open-btn")
    assert 'data-navbar-action="{{ open_action.v.action }}"' in tag
    assert 'id="{{ open_action.v.element_id }}"' in tag
    assert 'href="/?section=domains"' in tag
    assert 'aria-label="' in tag  # icon-only control exposes its name
    assert "open_action.v" in html and "'domainOpen'" in html


def test_top_bar_keeps_close_action():
    html = _read(BASE_HTML)
    tag = _tag(html, "ob-subnav-close-btn")
    assert "btn-requires-domain" in tag
    assert "'domainClose'" in html


def test_open_context_is_not_gated_on_a_saved_domain():
    """Open must work without saving: no btn-requires-domain disabling."""
    tag = _tag(_read(BASE_HTML), "ob-subnav-open-btn")
    assert "btn-requires-domain" not in tag


def test_chrome_order_is_context_open_close_save():
    html = _read(BASE_HTML)
    assert html.index("domainContextTrigger") < html.index("ob-subnav-open-btn")
    assert html.index("ob-subnav-open-btn") < html.index("ob-subnav-close-btn")
    assert html.index("ob-subnav-close-btn") < html.index("ob-subnav-save-btn")
    assert html.index("ob-subnav-save-btn") < html.index("activityCenterToggle")


def test_menu_config_declares_open_action_and_keeps_close():
    by_action = {a["action"]: a for a in _domain_navbar_actions()}
    assert by_action["domainOpen"]["element_id"] == "menuOpenDomain"
    assert by_action["domainOpen"]["icon"].startswith("bi-")
    assert by_action["domainClose"]["element_id"] == "menuCloseDomain"
    assert "domainSave" in by_action


def test_domain_open_is_whitelisted_for_navbar_dispatch():
    assert "domainOpen: true" in _read(BASE_UI_HANDLERS)


def test_domain_open_shows_contexts_popup_in_place_without_save_prompt():
    source = _read(NAVBAR_JS)
    body = source.split("async function domainOpen()", 1)[1].split("\n}\n", 1)[0]
    # No redirect: the popup is fetched and shown on the current page.
    assert "window.location" not in body
    assert "fetch('/registry/contexts-popup'" in body
    assert "getOrCreateInstance(modalEl).show()" in body
    assert "window.loadRegistryDomains(true)" in body
    assert "showCloseDomainDialog" not in body
    assert "closeCurrentDomain" not in body
    assert "closeDomainSession" not in body
    assert "window.domainOpen = domainOpen;" in source


def test_contexts_popup_route_serves_the_list_fragment():
    route = _read(REPO_ROOT / "src/front/routes/registry.py")
    assert '@router.get("/contexts-popup"' in route
    assert "partials/registry/_contexts_popup.html" in route
    fragment = _read(
        REPO_ROOT / "src/front/templates/partials/registry/_contexts_popup.html"
    )
    assert 'id="contextsPopupModal"' in fragment
    # registry.js renders the rows into this container.
    assert 'id="registryDomainsList"' in fragment
    # Header actions bound only on Home are not in the popup.
    assert "btnExportDomains" not in fragment
    assert "btnHomeNewDomain" not in fragment


def test_open_and_close_share_the_bare_chrome_icon_styles():
    css = _read(MAIN_CSS)
    rest = re.search(
        r"\.ob-subnav-save-btn,\s*\.ob-subnav-open-btn,\s*\.ob-subnav-close-btn\s*\{([^}]*)\}",
        css,
    )
    assert rest and "background: transparent" in rest.group(1)
    assert "border: 0" in rest.group(1)
