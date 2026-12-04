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


def test_domain_open_uses_the_shared_popup_without_save_prompt():
    source = _read(NAVBAR_JS)
    body = source.split("async function domainOpen()", 1)[1].split("\n}\n", 1)[0]
    # The same popup as Home, opened in place: no redirect, no close flow.
    assert "window.location" not in body
    assert "await window.openRegistryModal('domains');" in body
    assert "showCloseDomainDialog" not in body
    assert "closeCurrentDomain" not in body
    assert "closeDomainSession" not in body
    assert "window.domainOpen = domainOpen;" in source


def test_shared_popup_is_served_as_the_home_partial():
    route = _read(REPO_ROOT / "src/front/routes/registry.py")
    assert '@router.get("/modal"' in route
    assert "partials/registry/_registry_modal.html" in route
    fragment = _read(
        REPO_ROOT / "src/front/templates/partials/registry/_registry_modal.html"
    )
    # Same markup as Home: switcher, both panes, list and Export / Import.
    assert 'id="homeRegistryModal"' in fragment
    domains = _read(REPO_ROOT / "src/front/templates/partials/registry/_registry_domains.html")
    assert 'id="registryDomainsList"' in domains
    assert 'id="home-pane-tasks"' in fragment
    assert "partials/registry/_registry_domains.html" in fragment
    assert "_export_obx_modal.html" in fragment
    assert "_import_obx_modal.html" in fragment


def test_home_and_top_bar_share_one_popup_opener():
    registry_modal = _read(REPO_ROOT / "src/front/static/global/js/registry-modal.js")
    home_js = _read(REPO_ROOT / "src/front/static/home/js/home.js")
    assert "window.openRegistryModal = async function" in registry_modal
    assert "window.openRegistryModal(section)" in home_js
    assert "fetch('/registry/modal'" in registry_modal


def test_open_and_close_share_the_bare_chrome_icon_styles():
    css = _read(MAIN_CSS)
    rest = re.search(
        r"\.ob-subnav-save-btn,\s*\.ob-subnav-open-btn,\s*\.ob-subnav-close-btn\s*\{([^}]*)\}",
        css,
    )
    assert rest and "background: transparent" in rest.group(1)
    assert "border: 0" in rest.group(1)


def test_popup_layout_css_is_global_not_home_only():
    """Open on a workspace page must look like Home: the 80% layout lives in a
    stylesheet loaded by base.html, not in home.css."""
    css = _read(REPO_ROOT / "src/front/static/registry/css/registry-modal.css")
    home_css = _read(REPO_ROOT / "src/front/static/home/css/home.css")
    base = _read(REPO_ROOT / "src/front/templates/base.html")
    home_html = _read(REPO_ROOT / "src/front/templates/home.html")
    for selector in (".home-registry-dialog", "#homeRegistryModal.show", "#home-pane-tasks"):
        assert selector in css
        assert selector not in home_css
    assert "registry/css/registry-modal.css" in base
    assert "registry/css/registry-my-tasks.css" in base
    assert "registry-my-tasks.css" not in home_html
