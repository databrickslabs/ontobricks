"""Contracts for the Registry → Browse "Clone context" button, modal and route."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
REGISTRY_JS = (ROOT / "src/front/static/registry/js/registry.js").read_text(encoding="utf-8")
CLONE_JS = (ROOT / "src/front/static/registry/js/registry-clone.js").read_text(encoding="utf-8")
BASE_HTML = (ROOT / "src/front/templates/base.html").read_text(encoding="utf-8")
SETTINGS_ROUTER = (ROOT / "src/api/routers/internal/settings.py").read_text(encoding="utf-8")


def test_clone_button_is_admin_only_and_wired_on_each_context_row():
    assert 'registry-clone-btn" data-requires-app="admin"' in REGISTRY_JS
    assert "cloneRegistryDomain(row)" in REGISTRY_JS
    assert "'.registry-delete-btn, .registry-clone-btn'" in REGISTRY_JS, (
        "clicking the clone button must not toggle the version panel"
    )


def test_clone_script_is_loaded_after_registry_js():
    reg = BASE_HTML.index("registry/js/registry.js")
    clone = BASE_HTML.index("registry/js/registry-clone.js")
    assert clone > reg


def test_clone_modal_collects_name_version_and_base_uri():
    for hook in ("_name", "_version", "_uri"):
        assert "modalId + '" + hook + "'" in CLONE_JS
    assert "enforceDomainNameCamelCase" in CLONE_JS
    assert "base_uri_auto: uriAuto" in CLONE_JS
    assert "/settings/get-base-uri" in CLONE_JS
    assert "/clone'" in CLONE_JS


def test_clone_sorts_versions_latest_first_and_preselects_it():
    assert "i === 0 ? ' selected'" in CLONE_JS


def test_clone_route_is_admin_only_post():
    block = SETTINGS_ROUTER.split('"/registry/domains/{domain_name}/clone"', 1)[1][:200]
    assert "require(ROLE_ADMIN)" in block
