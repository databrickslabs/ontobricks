"""Contexts table layout rules must ship on every page that can host it.

The Home "Contexts" popup renders ``.registry-domain-table`` but ``home.html``
does not load ``config.css`` (only Settings / Domain do). The fixed layout and
truncation rules therefore live in ``registry.css`` (loaded by ``base.html``);
otherwise long descriptions stretch the table and push Load / Validate
buttons out of view.
"""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

FRONT = Path(__file__).resolve().parents[3] / "src/front"
BASE_HTML = (FRONT / "templates/base.html").read_text(encoding="utf-8")
HOME_HTML = (FRONT / "templates/home.html").read_text(encoding="utf-8")
REGISTRY_CSS = (FRONT / "static/registry/css/registry.css").read_text(encoding="utf-8")
CONFIG_CSS = (FRONT / "static/global/css/config.css").read_text(encoding="utf-8")

SELECTORS = (
    "#registryDomainsSection",
    "#registryDomainsList",
    ".registry-domain-table-wrapper",
    ".registry-domain-table {",
    ".registry-domain-table td.text-truncate",
    ".registry-version-panel td",
)


def test_base_loads_registry_css():
    assert "registry/css/registry.css" in BASE_HTML


def test_home_does_not_depend_on_config_css():
    assert "config.css" not in HOME_HTML


@pytest.mark.parametrize("selector", SELECTORS)
def test_contexts_table_rules_live_in_registry_css(selector):
    assert selector in REGISTRY_CSS
    assert selector not in CONFIG_CSS


def test_contexts_table_uses_fixed_layout():
    block = REGISTRY_CSS.split(".registry-domain-table {", 1)[1].split("}", 1)[0]
    assert "table-layout: fixed" in block
    assert "width: 100%" in block
