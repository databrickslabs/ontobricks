"""Tests for issue #254: admin-configurable LLM endpoint allowlist."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import (
    AuthorizationError,
    InfrastructureError,
    ValidationError,
)
from back.core.helpers.DatabricksHelpers import DatabricksHelpers
from back.core.sqlwizard import SQLWizardService
from back.objects.domain import Domain
from back.objects.domain.settings.SettingsService import SettingsService
from back.objects.domain.settings.WorkspaceUiSettings import WorkspaceUiSettings
from back.objects.session.GlobalConfigService import GlobalConfigService
from shared.llm_target import (
    AI_GATEWAY,
    SERVING,
    is_llm_endpoint_allowed,
    normalize_allowed_llm_endpoints,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
SETTINGS_HTML = REPO_ROOT / "src/front/templates/settings.html"
SETTINGS_JS = REPO_ROOT / "src/front/static/config/js/settings.js"

RCFG = {"catalog": "main", "schema": "ob"}
ALLOWED = [
    {"name": "ep-ok", "kind": SERVING},
    {"name": "c.s.gw_ok", "kind": AI_GATEWAY},
]
_GCS = "back.objects.session.global_config_service"
_CTX = (MagicMock(), "https://h", "tok", RCFG)


@pytest.fixture
def allowlist():
    """Make the app registry return a mutable allowlist (starts as ALLOWED)."""
    with (
        patch.object(
            DatabricksHelpers,
            "resolve_app_registry_context",
            return_value=("https://h", "tok", RCFG),
        ),
        patch.object(
            DatabricksHelpers,
            "get_databricks_host_and_token",
            return_value=("https://h", "tok"),
        ),
        patch(f"{_GCS}.get_allowed_llm_endpoints", return_value=ALLOWED) as getter,
    ):
        yield getter


class TestLlmTargetAllowlistHelpers:
    def test_normalize_empty_and_invalid(self):
        assert normalize_allowed_llm_endpoints(None) == []
        assert normalize_allowed_llm_endpoints([]) == []
        assert normalize_allowed_llm_endpoints("not-a-list") == []
        assert normalize_allowed_llm_endpoints([{"name": "   "}, "bad", {}]) == []

    def test_normalize_infers_kind_and_deduplicates(self):
        raw = [
            {"name": "databricks-meta-llama-3-3-70b-instruct", "kind": ""},
            {"name": "main.ai.claude_sonnet", "kind": ""},
            {"name": "databricks-meta-llama-3-3-70b-instruct", "kind": "serving"},
            {"name": "main.ai.claude_sonnet", "kind": "ai_gateway"},
        ]
        assert normalize_allowed_llm_endpoints(raw) == [
            {"name": "databricks-meta-llama-3-3-70b-instruct", "kind": SERVING},
            {"name": "main.ai.claude_sonnet", "kind": AI_GATEWAY},
        ]

    def test_is_allowed_empty_list_permits_everything(self):
        assert is_llm_endpoint_allowed("any-endpoint", SERVING, []) is True
        assert is_llm_endpoint_allowed("cat.sch.model", AI_GATEWAY, None) is True

    def test_is_allowed_enforces_name_and_kind(self):
        allowed = [
            {"name": "ep-a", "kind": SERVING},
            {"name": "cat.sch.gw", "kind": AI_GATEWAY},
        ]
        assert is_llm_endpoint_allowed("ep-a", SERVING, allowed) is True
        assert is_llm_endpoint_allowed("ep-a", AI_GATEWAY, allowed) is False
        assert is_llm_endpoint_allowed("cat.sch.gw", AI_GATEWAY, allowed) is True
        assert is_llm_endpoint_allowed("cat.sch.gw", "", allowed) is True
        assert is_llm_endpoint_allowed("ep-b", SERVING, allowed) is False
        assert is_llm_endpoint_allowed("", SERVING, allowed) is False


class TestGlobalConfigServiceAllowedLlms:
    def test_get_and_set_allowed_llm_endpoints(self):
        svc = GlobalConfigService()
        stored = {}

        fake_store = MagicMock()
        fake_store.backend = "lakebase"
        fake_store.load_global_config.side_effect = lambda: dict(stored)

        def _save(data):
            stored.clear()
            stored.update(data)
            return True, "ok"

        fake_store.save_global_config.side_effect = _save
        reg = {"catalog": "cat", "schema": "sch"}

        with patch.object(GlobalConfigService, "_store_for", return_value=fake_store):
            assert svc.get_allowed_llm_endpoints("https://h", "tok", reg) == []
            ok, _ = svc.set_allowed_llm_endpoints(
                "https://h",
                "tok",
                reg,
                [
                    {"name": "ep-1", "kind": "serving"},
                    {"name": "ep-1", "kind": "serving"},
                    {"name": "c.s.m", "kind": ""},
                ],
            )
            assert ok is True
            assert svc.get_allowed_llm_endpoints("https://h", "tok", reg) == [
                {"name": "ep-1", "kind": SERVING},
                {"name": "c.s.m", "kind": AI_GATEWAY},
            ]


class TestResolver:
    def test_returns_the_stored_list(self, allowlist):
        assert DatabricksHelpers.resolve_allowed_llm_endpoints(MagicMock()) == ALLOWED

    def test_unrestricted_without_a_registry(self, allowlist):
        with patch.object(
            DatabricksHelpers,
            "resolve_app_registry_context",
            return_value=("https://h", "tok", {"catalog": "", "schema": ""}),
        ):
            assert DatabricksHelpers.resolve_allowed_llm_endpoints(MagicMock()) == []
        allowlist.assert_not_called()

    def test_failed_read_is_unrestricted(self, allowlist):
        # Current behaviour: an unreadable registry does not block LLM features.
        allowlist.side_effect = RuntimeError("registry down")
        assert DatabricksHelpers.resolve_allowed_llm_endpoints(MagicMock()) == []


class TestRequireDomainLlm:
    """Every agent route resolves its LLM through ``require_domain_llm``."""

    @staticmethod
    def _run(name, kind=""):
        domain = SimpleNamespace(info={"llm_endpoint": name, "llm_endpoint_kind": kind})
        return DatabricksHelpers.require_domain_llm(domain, MagicMock())

    @pytest.mark.parametrize("entry", ALLOWED)
    def test_listed_endpoint_runs(self, allowlist, entry):
        assert self._run(**entry)[2:] == (entry["name"], entry["kind"])

    @pytest.mark.parametrize(
        ("name", "kind"), [("ep-blocked", SERVING), ("ep-ok", AI_GATEWAY)]
    )
    def test_unlisted_endpoint_is_rejected(self, allowlist, name, kind):
        with pytest.raises(ValidationError, match="admin-approved allowlist"):
            self._run(name, kind)

    def test_empty_list_allows_everything(self, allowlist):
        allowlist.return_value = []
        assert self._run("ep-blocked")[2] == "ep-blocked"


class TestSaveContext:
    @staticmethod
    def _domain(endpoint="", kind=""):
        session = MagicMock()
        session.info = {
            "name": "Test",
            "llm_endpoint": endpoint,
            "llm_endpoint_kind": kind,
        }
        session.ontology = {"base_uri": "http://test.org#", "name": "Test"}
        session.domain_folder = "test"
        session.current_version = "1"
        session.delta = {}
        session.triplestore = {"stats": {}}
        return session, Domain(session, MagicMock())

    def test_listed_endpoint_is_saved_trimmed_with_its_kind(self, allowlist):
        session, domain = self._domain()
        domain.save_domain_info(
            {"llm_endpoint": " c.s.gw_ok ", "base_uri": "http://test.org#"}
        )
        assert session.info["llm_endpoint"] == "c.s.gw_ok"
        assert session.info["llm_endpoint_kind"] == AI_GATEWAY

    def test_unlisted_endpoint_is_rejected_and_nothing_changes(self, allowlist):
        session, domain = self._domain("ep-ok", SERVING)
        before = dict(session.info)
        with pytest.raises(ValidationError, match="admin-approved allowlist"):
            domain.save_domain_info(
                {"llm_endpoint": "ep-blocked", "description": "new"}
            )
        assert session.info == before
        session.save.assert_not_called()

    def test_a_blocked_selection_can_be_cleared(self, allowlist):
        session, domain = self._domain("ep-blocked", SERVING)
        domain.save_domain_info({"llm_endpoint": "", "base_uri": "http://test.org#"})
        assert session.info["llm_endpoint"] == ""
        assert session.info["llm_endpoint_kind"] == ""

    def test_context_with_a_blocked_endpoint_still_loads(self, allowlist):
        _, domain = self._domain("ep-blocked", SERVING)
        assert domain.get_domain_info()["info"]["llm_endpoint"] == "ep-blocked"


class TestSettingsService:
    _SS_GCS = "back.objects.domain.settings.SettingsService.global_config_service"

    def test_non_admin_never_reaches_the_store(self):
        with (
            patch.object(
                SettingsService,
                "require_admin_error",
                side_effect=AuthorizationError("no"),
            ),
            patch(f"{self._SS_GCS}.set_allowed_llm_endpoints") as setter,
            pytest.raises(AuthorizationError),
        ):
            WorkspaceUiSettings.save_allowed_llm_endpoints_result(
                ALLOWED, "u@x", "tok", MagicMock(), MagicMock()
            )
        setter.assert_not_called()

    def test_storage_failure_surfaces(self):
        with (
            patch.object(SettingsService, "require_admin_error"),
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch(
                f"{self._SS_GCS}.set_allowed_llm_endpoints",
                return_value=(False, "boom"),
            ),
            pytest.raises(InfrastructureError),
        ):
            WorkspaceUiSettings.save_allowed_llm_endpoints_result(
                ALLOWED, "u@x", "tok", MagicMock(), MagicMock()
            )


class TestRoutes:
    """Through the real app: routing, body parsing and error mapping."""

    @pytest.fixture
    def discovered(self, client):
        databricks = MagicMock()
        databricks.get_ai_gateway_model_services.return_value = [
            {"name": "c.s.gw_ok", "kind": AI_GATEWAY},
            {"name": "c.s.gw_no", "kind": AI_GATEWAY},
        ]
        with (
            patch(
                "api.routers.internal.mapping.get_databricks_client",
                return_value=databricks,
            ),
            patch.object(
                SQLWizardService,
                "get_model_serving_endpoints",
                return_value=[{"name": "ep-ok"}, {"name": "ep-no"}],
            ),
        ):
            yield client

    @staticmethod
    def _names(response):
        assert response.status_code == 200
        body = response.json()
        return [e["name"] for e in body["endpoints"]], body["restricted"]

    def test_picker_lists_only_allowed_endpoints(self, allowlist, discovered):
        response = discovered.get("/mapping/wizard/llm-endpoints")
        assert self._names(response) == (["c.s.gw_ok", "ep-ok"], True)

    def test_picker_is_unfiltered_when_the_list_is_empty(self, allowlist, discovered):
        allowlist.return_value = []
        names, restricted = self._names(discovered.get("/mapping/wizard/llm-endpoints"))
        assert len(names) == 4 and restricted is False

    def test_include_all_bypasses_the_filter_for_admins(self, allowlist, discovered):
        with patch.object(SettingsService, "require_admin_error") as gate:
            names, _ = self._names(
                discovered.get("/mapping/wizard/llm-endpoints?include_all=true")
            )
        gate.assert_called_once()
        assert len(names) == 4

    def test_include_all_is_forbidden_for_non_admins(self, allowlist, discovered):
        with patch.object(
            SettingsService, "require_admin_error", side_effect=AuthorizationError("no")
        ):
            response = discovered.get("/mapping/wizard/llm-endpoints?include_all=true")
        assert response.status_code == 403

    def test_save_is_forbidden_for_non_admins(self, client):
        with patch.object(
            SettingsService, "require_admin_error", side_effect=AuthorizationError("no")
        ):
            response = client.post(
                "/settings/save-allowed-llm-endpoints",
                json={"allowed_llm_endpoints": ALLOWED},
            )
        assert response.status_code == 403

    def test_save_rejects_a_non_list(self, client):
        response = client.post(
            "/settings/save-allowed-llm-endpoints",
            json={"allowed_llm_endpoints": "ep-ok"},
        )
        assert response.status_code == 400

    def test_save_then_read_round_trip(self, client):
        store = MagicMock(backend="lakebase")
        saved = {}
        store.load_global_config.side_effect = lambda: dict(saved)
        store.save_global_config.side_effect = lambda data: (
            saved.update(data) or (True, "ok")
        )
        with (
            patch.object(SettingsService, "_resolve_context", return_value=_CTX),
            patch.object(GlobalConfigService, "_store_for", return_value=store),
            patch(
                "back.objects.domain.settings.SettingsService.global_config_service",
                GlobalConfigService(),
            ),
        ):
            post = client.post(
                "/settings/save-allowed-llm-endpoints",
                json={"allowed_llm_endpoints": ALLOWED + ALLOWED},
            )
            read = client.get("/settings/allowed-llm-endpoints")
        assert post.status_code == read.status_code == 200
        assert read.json()["allowed_llm_endpoints"] == ALLOWED
        assert saved["allowed_llm_endpoints"] == ALLOWED


class TestSettingsPage:
    def test_toggle_is_inert_until_hydrated_and_lives_under_parameters(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        at = html.index('id="allowedLlmsRestrict"')
        assert "disabled" in html[at:].split(">", 1)[0]
        assert (
            html.index('id="glpane-parameters"')
            < at
            < html.index('id="glpane-experimental"')
        )

    def test_script_loads_before_settings_js_which_calls_it(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        assert html.index("settings-allowed-llms.js") < html.index("js/settings.js")
        js = SETTINGS_JS.read_text(encoding="utf-8")
        assert "window.AllowedLlms?.load()" in js
        assert "await window.AllowedLlms?.save()" in js

    def test_available_list_with_its_filter_is_left_of_the_allowed_list(self):
        html = SETTINGS_HTML.read_text(encoding="utf-8")
        ids = [
            "allowedLlmsSearch",
            "allowedLlmsAvailable",
            "allowedLlmsAdd",
            "allowedLlmsRemove",
            "allowedLlmsSelected",
        ]
        positions = [html.index(f' id="{i}"') for i in ids]
        assert positions == sorted(positions)
