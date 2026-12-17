"""Settings → Global toggle for Ontology → Evolve (off by default).

Covers the storage getter/setter, the admin-gated service methods, the
fail-closed resolver, the menu gating (a switched-off Evolve is not offered in
any menu) and the Settings page wiring. There is deliberately no environment
variable behind the toggle: unset, unreadable and unparseable all mean "off".
"""

from __future__ import annotations

import copy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import AuthorizationError, InfrastructureError
from back.core.helpers import DatabricksHelpers
from back.objects.domain.settings.SettingsService import SettingsService
from back.objects.domain.settings.WorkspaceUiSettings import WorkspaceUiSettings
from back.objects.session.GlobalConfigService import GlobalConfigService
from front.config import filter_menu, get_menu_by_id, get_menu_config

REPO_ROOT = Path(__file__).resolve().parents[3]
SETTINGS_HTML = REPO_ROOT / "src/front/templates/settings.html"
SETTINGS_JS = REPO_ROOT / "src/front/static/config/js/settings.js"
ONTOLOGY_HTML = REPO_ROOT / "src/front/templates/ontology.html"

RCFG = {"catalog": "main", "schema": "ob"}


def _svc(stored: dict) -> GlobalConfigService:
    """A service whose ``load`` returns *stored* without touching a registry."""
    svc = GlobalConfigService()
    svc.load = lambda *a, **k: dict(stored)  # type: ignore[assignment]
    return svc


class TestGetEvolutionEnabled:
    def test_unset_is_off(self):
        assert _svc({}).get_evolution_enabled("", "", RCFG) is False

    def test_true_is_on(self):
        assert _svc({"evolution_enabled": True}).get_evolution_enabled("", "", RCFG)

    @pytest.mark.parametrize("raw", ["true", "TRUE", " yes ", "on", "1"])
    def test_truthy_strings(self, raw):
        assert _svc({"evolution_enabled": raw}).get_evolution_enabled("", "", RCFG)

    @pytest.mark.parametrize("raw", ["false", "FALSE", " no ", "off", "0", "", "maybe"])
    def test_falsy_or_unparseable_strings_are_off(self, raw):
        # A text column can round-trip "false"; it must never read back as on.
        assert (
            _svc({"evolution_enabled": raw}).get_evolution_enabled("", "", RCFG)
            is False
        )


class TestSetEvolutionEnabled:
    def test_persists_a_real_bool(self):
        svc = _svc({})
        captured = {}
        svc._save = lambda h, t, r, updates: captured.update(updates) or (True, "ok")
        svc.set_evolution_enabled("", "", RCFG, True)
        assert captured == {"evolution_enabled": True}

    def test_persists_an_explicit_off(self):
        svc = _svc({})
        captured = {}
        svc._save = lambda h, t, r, updates: captured.update(updates) or (True, "ok")
        svc.set_evolution_enabled("", "", RCFG, False)
        assert captured == {"evolution_enabled": False}


def _settings() -> MagicMock:
    return MagicMock()


_CTX = (MagicMock(), "https://h", "tok", RCFG)
_GCS = "back.objects.domain.settings.SettingsService.global_config_service"


class TestServiceRead:
    def test_reports_the_stored_value(self):
        with (
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(f"{_GCS}.get_evolution_enabled", return_value=True),
        ):
            r = WorkspaceUiSettings.get_evolution_enabled_result(
                MagicMock(), _settings()
            )
        assert r == {"success": True, "evolution_enabled": True}

    def test_lookup_failure_is_off(self):
        with (
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(
                f"{_GCS}.get_evolution_enabled",
                side_effect=RuntimeError("registry down"),
            ),
        ):
            r = WorkspaceUiSettings.get_evolution_enabled_result(
                MagicMock(), _settings()
            )
        assert r == {"success": True, "evolution_enabled": False}


class TestServiceWrite:
    def test_requires_admin_before_writing(self):
        with (
            patch.object(
                SettingsService,
                "require_admin_error",
                side_effect=AuthorizationError("no"),
            ),
            patch(f"{_GCS}.set_evolution_enabled") as setter,
        ):
            with pytest.raises(AuthorizationError):
                WorkspaceUiSettings.save_evolution_enabled_result(
                    True, "u@x", "tok", MagicMock(), _settings()
                )
        setter.assert_not_called()

    def test_persists_and_echoes_the_value(self):
        with (
            patch.object(SettingsService, "require_admin_error"),
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(
                f"{_GCS}.set_evolution_enabled", return_value=(True, "saved")
            ) as setter,
        ):
            r = WorkspaceUiSettings.save_evolution_enabled_result(
                True, "u@x", "tok", MagicMock(), _settings()
            )
        assert r == {"success": True, "evolution_enabled": True}
        assert setter.call_args[0][3] is True

    def test_storage_failure_surfaces(self):
        with (
            patch.object(SettingsService, "require_admin_error"),
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(f"{_GCS}.set_evolution_enabled", return_value=(False, "boom")),
        ):
            with pytest.raises(InfrastructureError):
                WorkspaceUiSettings.save_evolution_enabled_result(
                    True, "u@x", "tok", MagicMock(), _settings()
                )


_SESSION_GCS = "back.objects.session.global_config_service"


class TestResolver:
    def _resolve(self, *, cfg=RCFG, getter=True, ctx_error=None):
        with (
            patch.object(
                DatabricksHelpers,
                "resolve_app_registry_context",
                side_effect=ctx_error,
                return_value=("https://h", "tok", cfg),
            ),
            patch(f"{_SESSION_GCS}.get_evolution_enabled", return_value=getter),
        ):
            return DatabricksHelpers.resolve_evolution_enabled(MagicMock())

    def test_on_when_the_admin_turned_it_on(self):
        assert self._resolve(getter=True) is True

    def test_off_when_the_admin_left_it_off(self):
        assert self._resolve(getter=False) is False

    def test_off_without_a_registry(self):
        assert self._resolve(cfg={"catalog": "", "schema": ""}, getter=True) is False

    def test_off_when_the_lookup_fails(self):
        # A failed read must never make an opt-in feature appear.
        assert self._resolve(ctx_error=RuntimeError("no creds")) is False


def _menu():
    return {
        "id": "ontology",
        "groups": [
            {
                "id": "design",
                "title": "Design",
                "items": [
                    {"id": "entities", "label": "Entities"},
                    {"id": "evolve", "label": "Evolve", "feature": "evolution"},
                ],
            },
            {
                "id": "lab",
                "title": "Lab",
                "items": [{"id": "x", "label": "X", "feature": "evolution"}],
            },
        ],
    }


class TestFilterMenu:
    def test_gated_item_is_hidden_when_off(self):
        out = filter_menu(_menu(), lambda name: False)
        ids = [i["id"] for g in out["groups"] for i in g["items"]]
        assert ids == ["entities"]

    def test_gated_item_is_kept_when_on(self):
        out = filter_menu(_menu(), lambda name: True)
        ids = [i["id"] for g in out["groups"] for i in g["items"]]
        assert ids == ["entities", "evolve", "x"]

    def test_group_left_empty_is_dropped(self):
        out = filter_menu(_menu(), lambda name: False)
        assert [g["id"] for g in out["groups"]] == ["design"]

    def test_input_is_not_mutated(self):
        menu = _menu()
        before = copy.deepcopy(menu)
        filter_menu(menu, lambda name: False)
        assert menu == before

    def test_none_passes_through(self):
        assert filter_menu(None, lambda name: True) is None

    def test_the_shipped_menu_gates_evolve_communities_and_patterns(self):
        gated = [
            item["id"]
            for menu in get_menu_config()["menus"]
            for group in menu.get("groups", [])
            for item in group.get("items", [])
            if item.get("feature")
        ]
        assert gated == ["evolve", "communities", "patterns"]
        evolve = get_menu_by_id("ontology")
        off = filter_menu(evolve, lambda name: False)
        assert "evolve" not in [i["id"] for g in off["groups"] for i in g["items"]]


def _render(source: str, *, evolution: bool, **ctx) -> str:
    from front.fastapi.dependencies import templates

    request = SimpleNamespace(state=SimpleNamespace(features={"evolution": evolution}))
    return templates.env.from_string(source).render(request=request, **ctx)


_SIDEBAR = (
    "{% set sidebar_menu = get_menu('ontology') %}"
    '{% include "partials/layout/_sidebar_nav.html" %}'
)
_HOME = (
    "{% set workspace_home_menu = get_menu('ontology') %}"
    '{% include "partials/layout/_workspace_home.html" %}'
)


class TestMenusDoNotOfferEvolveWhenOff:
    def test_sidebar_hides_the_entry(self):
        html = _render(_SIDEBAR, evolution=False)
        assert 'data-section="designchecks"' in html
        assert 'data-section="evolve"' not in html

    def test_sidebar_offers_the_entry_when_on(self):
        assert 'data-section="evolve"' in _render(_SIDEBAR, evolution=True)

    def test_workspace_home_hides_the_tile(self):
        html = _render(_HOME, evolution=False)
        assert 'data-section="designchecks"' in html
        assert 'data-section="evolve"' not in html

    def test_workspace_home_shows_the_tile_when_on(self):
        assert 'data-section="evolve"' in _render(_HOME, evolution=True)

    def test_workspace_map_hides_the_entry(self):
        src = '{% include "partials/layout/_workspace_map_modal.html" %}'
        off = _render(src, evolution=False)
        on = _render(src, evolution=True)
        assert "section=evolve" not in off
        assert "section=evolve" in on

    def test_unknown_feature_is_off(self):
        from front.fastapi.dependencies import request_feature_enabled

        assert request_feature_enabled(None, "nope") is False

    def test_feature_is_resolved_once_per_request(self):
        from front.fastapi import dependencies

        request = SimpleNamespace(state=SimpleNamespace())
        calls = []

        def resolver(settings):
            calls.append(1)
            return True

        with patch.dict(dependencies._FEATURE_RESOLVERS, {"evolution": resolver}):
            assert dependencies.request_feature_enabled(request, "evolution") is True
            assert dependencies.request_feature_enabled(request, "evolution") is True
        assert len(calls) == 1


class TestOntologyPageGating:
    def test_section_and_assets_only_ship_when_on(self):
        html = ONTOLOGY_HTML.read_text(encoding="utf-8")
        gate = "{% if feature_enabled('evolution') %}"
        for needle in (
            'id="evolve-section"',
            "ontology-evolve.css",
            "ontology-evolve.js",
        ):
            before = html[: html.index(needle)]
            assert before.rfind(gate) > before.rfind("{% endif %}"), needle


class TestSettingsPage:
    def test_checkbox_is_unchecked_and_inert_until_hydrated(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        tag = html[html.index('id="evolutionEnabled"') :].split(">", 1)[0]
        assert "checked" not in tag
        assert "disabled" in tag

    def test_global_has_parameters_and_experimental_tabs(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        assert 'class="nav nav-tabs ob-tabs nav-fill" id="globalTabs"' in html
        assert 'id="gltab-parameters"' in html and "Parameters" in html
        assert 'id="gltab-experimental"' in html and "Experimental features" in html

    def test_evolve_lives_in_the_experimental_tab_only(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        experimental = html.index('id="glpane-experimental"')
        parameters = html.index('id="glpane-parameters"')
        assert parameters < experimental
        # Evolve is after the experimental pane opens; the regular parameters
        # (and the Save button, shared by both tabs) stay out of it.
        assert html.index('id="evolutionEnabled"') > experimental
        for param in ("baseUriDefault", "analyticsJobEnabled", "registryCacheTtl"):
            assert parameters < html.index(f'id="{param}"') < experimental

    def test_wired_to_the_settings_endpoints(self):
        js = SETTINGS_JS.read_text(encoding="utf-8")
        assert "/settings/evolution-enabled" in js
        assert "/settings/save-evolution-enabled" in js

    def test_unhydrated_box_is_never_saved(self):
        js = SETTINGS_JS.read_text(encoding="utf-8")
        assert "evolutionInput && evolutionHydrated" in js

    def test_no_environment_variable_is_mentioned(self):
        for path in (SETTINGS_HTML, SETTINGS_JS):
            assert "ONTOBRICKS_EVOLUTION_ENABLED" not in path.read_text(
                encoding="utf-8"
            )
