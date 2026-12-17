"""Settings → Global toggle for Intelligence → Communities (on by default).

Mirror of ``test_evolution_toggle.py`` with the opposite default: unset,
unreadable and unparseable all mean "on"; only an explicit admin "off" hides the
feature from the menus and makes detect / materialize refuse new work. Reads and
Purge stay open so an already materialized partition keeps working.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import AuthorizationError, InfrastructureError, ValidationError
from back.core.helpers import DatabricksHelpers
from back.objects.domain.settings.SettingsService import SettingsService
from back.objects.domain.settings.WorkspaceUiSettings import WorkspaceUiSettings
from back.objects.session.GlobalConfigService import GlobalConfigService
from front.config import filter_menu, get_menu_by_id

REPO_ROOT = Path(__file__).resolve().parents[3]
SETTINGS_HTML = REPO_ROOT / "src/front/templates/settings.html"
SETTINGS_JS = REPO_ROOT / "src/front/static/config/js/settings.js"
INTELLIGENCE_HTML = REPO_ROOT / "src/front/templates/intelligence.html"

RCFG = {"catalog": "main", "schema": "ob"}
_CTX = (MagicMock(), "https://h", "tok", RCFG)
_GCS = "back.objects.domain.settings.SettingsService.global_config_service"
_SESSION_GCS = "back.objects.session.global_config_service"


def _svc(stored: dict) -> GlobalConfigService:
    svc = GlobalConfigService()
    svc.load = lambda *a, **k: dict(stored)  # type: ignore[assignment]
    return svc


class TestGetCommunitiesEnabled:
    def test_unset_is_on(self):
        assert _svc({}).get_communities_enabled("", "", RCFG) is True

    def test_explicit_off(self):
        assert (
            _svc({"communities_enabled": False}).get_communities_enabled("", "", RCFG)
            is False
        )

    @pytest.mark.parametrize("raw", ["false", "FALSE", " no ", "off", "0"])
    def test_falsy_strings_are_off(self, raw):
        assert (
            _svc({"communities_enabled": raw}).get_communities_enabled("", "", RCFG)
            is False
        )

    @pytest.mark.parametrize("raw", ["true", "on", "1", "", "maybe"])
    def test_truthy_or_unparseable_strings_are_on(self, raw):
        assert _svc({"communities_enabled": raw}).get_communities_enabled("", "", RCFG)


class TestSetCommunitiesEnabled:
    @pytest.mark.parametrize("value", [True, False])
    def test_persists_a_real_bool(self, value):
        svc = _svc({})
        captured = {}
        svc._save = lambda h, t, r, updates: captured.update(updates) or (True, "ok")
        svc.set_communities_enabled("", "", RCFG, value)
        assert captured == {"communities_enabled": value}


class TestServiceRead:
    def test_reports_the_stored_value(self):
        with (
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(f"{_GCS}.get_communities_enabled", return_value=False),
        ):
            r = WorkspaceUiSettings.get_communities_enabled_result(
                MagicMock(), MagicMock()
            )
        assert r == {"success": True, "communities_enabled": False}

    def test_lookup_failure_is_on(self):
        with (
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(
                f"{_GCS}.get_communities_enabled",
                side_effect=RuntimeError("registry down"),
            ),
        ):
            r = WorkspaceUiSettings.get_communities_enabled_result(
                MagicMock(), MagicMock()
            )
        assert r == {"success": True, "communities_enabled": True}


class TestServiceWrite:
    def test_requires_admin_before_writing(self):
        with (
            patch.object(
                SettingsService,
                "require_admin_error",
                side_effect=AuthorizationError("no"),
            ),
            patch(f"{_GCS}.set_communities_enabled") as setter,
        ):
            with pytest.raises(AuthorizationError):
                WorkspaceUiSettings.save_communities_enabled_result(
                    False, "u@x", "tok", MagicMock(), MagicMock()
                )
        setter.assert_not_called()

    def test_persists_and_echoes_the_value(self):
        with (
            patch.object(SettingsService, "require_admin_error"),
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(
                f"{_GCS}.set_communities_enabled", return_value=(True, "saved")
            ) as setter,
        ):
            r = WorkspaceUiSettings.save_communities_enabled_result(
                False, "u@x", "tok", MagicMock(), MagicMock()
            )
        assert r == {"success": True, "communities_enabled": False}
        assert setter.call_args[0][3] is False

    def test_storage_failure_surfaces(self):
        with (
            patch.object(SettingsService, "require_admin_error"),
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(f"{_GCS}.set_communities_enabled", return_value=(False, "boom")),
        ):
            with pytest.raises(InfrastructureError):
                WorkspaceUiSettings.save_communities_enabled_result(
                    False, "u@x", "tok", MagicMock(), MagicMock()
                )


class TestResolver:
    def _resolve(self, *, cfg=RCFG, getter=True, ctx_error=None):
        with (
            patch.object(
                DatabricksHelpers,
                "resolve_app_registry_context",
                side_effect=ctx_error,
                return_value=("https://h", "tok", cfg),
            ),
            patch(f"{_SESSION_GCS}.get_communities_enabled", return_value=getter),
        ):
            return DatabricksHelpers.resolve_communities_enabled(MagicMock())

    def test_on_when_enabled(self):
        assert self._resolve(getter=True) is True

    def test_off_when_the_admin_turned_it_off(self):
        assert self._resolve(getter=False) is False

    def test_on_without_a_registry(self):
        assert self._resolve(cfg={"catalog": "", "schema": ""}, getter=False) is True

    def test_on_when_the_lookup_fails(self):
        # A failed read must never hide a feature that ships on.
        assert self._resolve(ctx_error=RuntimeError("no creds")) is True


def _communities_ids(menu):
    return [i["id"] for g in menu["groups"] for i in g["items"]]


class TestMenus:
    def test_entry_is_gated_by_the_communities_feature(self):
        items = {
            i["id"]: i
            for g in get_menu_by_id("digitaltwin")["groups"]
            for i in g["items"]
        }
        assert items["communities"]["feature"] == "communities"

    def test_hidden_when_off_and_siblings_stay(self):
        out = filter_menu(get_menu_by_id("digitaltwin"), lambda n: n != "communities")
        ids = _communities_ids(out)
        assert "communities" not in ids
        assert {"analytics", "patterns", "cohorts"} <= set(ids)

    def test_offered_when_on(self):
        out = filter_menu(get_menu_by_id("digitaltwin"), lambda n: True)
        assert "communities" in _communities_ids(out)

    def test_feature_resolver_is_registered(self):
        from front.fastapi import dependencies

        assert "communities" in dependencies._FEATURE_RESOLVERS


def _render(source: str, *, communities: bool) -> str:
    from front.fastapi.dependencies import templates

    request = SimpleNamespace(
        state=SimpleNamespace(features={"communities": communities})
    )
    return templates.env.from_string(source).render(request=request)


_SIDEBAR = (
    "{% set sidebar_menu = get_menu('digitaltwin') %}"
    "{% set sidebar_external_base = '/dtwin/' %}"
    "{% set sidebar_local_route_prefix = '/intelligence/' %}"
    '{% include "partials/layout/_sidebar_nav.html" %}'
)
_HOME = (
    "{% set workspace_home_menu = get_menu('digitaltwin') %}"
    '{% include "partials/layout/_workspace_home.html" %}'
)


class TestMenusDoNotOfferCommunitiesWhenOff:
    def test_sidebar(self):
        off = _render(_SIDEBAR, communities=False)
        assert 'data-section="analytics"' in off
        assert 'data-section="communities"' not in off
        assert 'data-section="communities"' in _render(_SIDEBAR, communities=True)

    def test_workspace_home(self):
        off = _render(_HOME, communities=False)
        assert 'section=patterns' in off
        assert 'section=communities' not in off
        assert 'section=communities' in _render(_HOME, communities=True)

    def test_workspace_map(self):
        src = '{% include "partials/layout/_workspace_map_modal.html" %}'
        assert "section=communities" not in _render(src, communities=False)
        assert "section=communities" in _render(src, communities=True)


class TestIntelligencePageGating:
    def test_section_and_script_only_ship_when_on(self):
        html = INTELLIGENCE_HTML.read_text(encoding="utf-8")
        gate = "{% if feature_enabled('communities') %}"
        for needle in ('id="communities-section"', "intelligence-communities.js"):
            before = html[: html.index(needle)]
            assert before.rfind(gate) > before.rfind("{% endif %}"), needle


class TestApiGate:
    def test_refuses_when_off(self):
        from api.routers.internal import dtwin

        with patch.object(dtwin, "resolve_communities_enabled", return_value=False):
            with pytest.raises(ValidationError):
                dtwin._require_communities_enabled(MagicMock())

    def test_allows_when_on(self):
        from api.routers.internal import dtwin

        with patch.object(dtwin, "resolve_communities_enabled", return_value=True):
            dtwin._require_communities_enabled(MagicMock())

    def test_only_work_starting_routes_are_gated(self):
        src = (REPO_ROOT / "src/api/routers/internal/dtwin.py").read_text(
            encoding="utf-8"
        )

        def body(name: str) -> str:
            start = src.index(f"async def {name}(")
            return src[start : src.index("\n@router.", start)]

        for gated in ("detect_clusters", "materialize_clusters"):
            assert "_require_communities_enabled(settings)" in body(gated)
        for open_ in (
            "latest_clusters",
            "current_clusters",
            "cluster_members",
            "cluster_assignments",
            "delete_current_clusters",
        ):
            assert "_require_communities_enabled" not in body(open_)


class TestSettingsPage:
    def test_checkbox_is_inert_until_hydrated(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        tag = html[html.index('id="communitiesEnabled"') :].split(">", 1)[0]
        assert "checked" not in tag
        assert "disabled" in tag

    def test_lives_in_the_experimental_tab(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        experimental = html.index('id="glpane-experimental"')
        assert html.index('id="communitiesEnabled"') > experimental

    def test_wired_to_the_settings_endpoints(self):
        js = SETTINGS_JS.read_text(encoding="utf-8")
        assert "/settings/communities-enabled" in js
        assert "/settings/save-communities-enabled" in js

    def test_unhydrated_box_is_never_saved(self):
        js = SETTINGS_JS.read_text(encoding="utf-8")
        assert "communitiesInput && communitiesHydrated" in js

    def test_page_title_has_experimental_badge(self):
        html = (
            REPO_ROOT
            / "src/front/templates/partials/intelligence/_intel_communities.html"
        ).read_text(encoding="utf-8")
        assert "Experimental feature" in html
        assert "bi-flask" in html
