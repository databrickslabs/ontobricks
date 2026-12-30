"""Unit tests for ``scripts/_internal/_mcp_legacy_connection.py``."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from databricks.sdk.errors import NotFound
from databricks.sdk.service.apps import AppPermissionLevel
from databricks.sdk.service.catalog import ConnectionType, Privilege, SecurableType

_SCRIPT_PATH = (
    Path(__file__).resolve().parents[3]
    / "scripts"
    / "_internal"
    / "_mcp_legacy_connection.py"
)


def _load_module():
    spec = importlib.util.spec_from_file_location("_mcp_legacy_connection", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load_module()


class TestEnvAndNaming:
    @pytest.mark.parametrize(
        "value,expected",
        [
            ("true", True),
            ("TRUE", True),
            ("1", True),
            ("yes", True),
            ("false", False),
            ("0", False),
            ("", False),
        ],
    )
    def test_is_legacy_mcp_enabled(self, value: str, expected: bool):
        assert mod.is_legacy_mcp_enabled({"ONTOBRICKS_MCP_LEGACY": value}) is expected

    def test_is_legacy_mcp_enabled_unset(self):
        assert mod.is_legacy_mcp_enabled({}) is False

    def test_default_connection_name_sanitizes_hyphens(self):
        assert mod.default_connection_name("10x-demo", "mcp-ontobricks-10x") == (
            "ontobricks_mcp_10x_demo"
        )

    def test_default_sp_display_name(self):
        assert mod.default_sp_display_name("10x", "mcp-ontobricks-10x") == (
            "ontobricks-mcp-connector-10x"
        )


def _make_mock_client(
    *,
    app_url: str = "https://mcp-ontobricks-10x.aws.databricksapps.com/",
    workspace_host: str = "https://fe-vm-demo.cloud.databricks.com/",
    existing_sps: list | None = None,
    existing_connection: object | None = None,
) -> MagicMock:
    client = MagicMock()
    client.config.host = workspace_host
    client.apps.get.return_value = SimpleNamespace(url=app_url)
    client.service_principals.list.return_value = existing_sps or []
    client.service_principals.create.return_value = SimpleNamespace(
        id="999001", application_id="sp-app-uuid-1", display_name="ontobricks-mcp-connector-10x"
    )
    client.service_principal_secrets_proxy.create.return_value = SimpleNamespace(
        secret="dose-secret-xyz"
    )
    if existing_connection is None:
        client.connections.get.side_effect = NotFound("not found")
    else:
        client.connections.get.return_value = existing_connection
    return client


class TestEnsureLegacyMcpConnection:
    def test_creates_sp_grants_app_and_creates_connection(self):
        client = _make_mock_client()

        result = mod.ensure_legacy_mcp_connection(
            client,
            mcp_app_name="mcp-ontobricks-10x",
            app_name="ontobricks-10x",
            conn_name="ontobricks_mcp_10x",
            sp_display_name="ontobricks-mcp-connector-10x",
        )

        assert result["action"] == "created"
        assert result["connection_name"] == "ontobricks_mcp_10x"
        assert result["mcp_url"] == "https://mcp-ontobricks-10x.aws.databricksapps.com/mcp"

        # SP created, granted CAN_USE on MCP app and CAN_MANAGE on main app
        client.service_principals.create.assert_called_once_with(
            display_name="ontobricks-mcp-connector-10x"
        )
        assert client.apps.update_permissions.call_count == 2
        mcp_acl_call, main_acl_call = client.apps.update_permissions.call_args_list
        assert mcp_acl_call.kwargs["app_name"] == "mcp-ontobricks-10x"
        assert mcp_acl_call.kwargs["access_control_list"][0].service_principal_name == "sp-app-uuid-1"
        assert mcp_acl_call.kwargs["access_control_list"][0].permission_level == AppPermissionLevel.CAN_USE
        assert main_acl_call.kwargs["app_name"] == "ontobricks-10x"
        assert main_acl_call.kwargs["access_control_list"][0].service_principal_name == "sp-app-uuid-1"
        assert main_acl_call.kwargs["access_control_list"][0].permission_level == AppPermissionLevel.CAN_MANAGE

        # Secret minted & UC HTTP connection created with is_mcp_connection="true"
        client.service_principal_secrets_proxy.create.assert_called_once_with(
            service_principal_id="999001"
        )
        create_call = client.connections.create.call_args
        assert create_call.kwargs["name"] == "ontobricks_mcp_10x"
        assert create_call.kwargs["connection_type"] == ConnectionType.HTTP
        opts = create_call.kwargs["options"]
        assert opts["host"] == "https://mcp-ontobricks-10x.aws.databricksapps.com"
        assert opts["port"] == "443"
        assert opts["base_path"] == "/mcp"
        assert opts["is_mcp_connection"] == "true"
        assert opts["client_id"] == "sp-app-uuid-1"
        assert opts["client_secret"] == "dose-secret-xyz"
        assert opts["oauth_scope"] == "all-apis"
        assert opts["token_endpoint"] == "https://fe-vm-demo.cloud.databricks.com/oidc/v1/token"

        # USE_CONNECTION granted to account users
        grant_call = client.grants.update.call_args
        assert grant_call.kwargs["securable_type"] == SecurableType.CONNECTION.value
        assert grant_call.kwargs["full_name"] == "ontobricks_mcp_10x"
        changes = grant_call.kwargs["changes"]
        assert changes[0].principal == "account users"
        assert changes[0].add == [Privilege.USE_CONNECTION]

    def test_idempotent_when_connection_matches(self):
        existing_sp = SimpleNamespace(
            id="999001",
            application_id="sp-app-uuid-1",
            display_name="ontobricks-mcp-connector-10x",
        )
        existing_conn = SimpleNamespace(
            options={
                "host": "https://mcp-ontobricks-10x.aws.databricksapps.com",
                "base_path": "/mcp",
                "is_mcp_connection": "true",
            }
        )
        client = _make_mock_client(
            existing_sps=[existing_sp], existing_connection=existing_conn
        )

        result = mod.ensure_legacy_mcp_connection(
            client,
            mcp_app_name="mcp-ontobricks-10x",
            conn_name="ontobricks_mcp_10x",
            sp_display_name="ontobricks-mcp-connector-10x",
        )

        assert result["action"] == "unchanged"
        client.service_principals.create.assert_not_called()
        client.service_principal_secrets_proxy.create.assert_not_called()
        client.connections.create.assert_not_called()
        client.connections.update.assert_not_called()
        client.apps.update_permissions.assert_called_once()
        client.grants.update.assert_called_once()

    def test_updates_connection_when_host_changes(self):
        existing_sp = SimpleNamespace(
            id="999001",
            application_id="sp-app-uuid-1",
            display_name="ontobricks-mcp-connector-10x",
        )
        existing_conn = SimpleNamespace(
            options={
                "host": "https://old-mcp-url.aws.databricksapps.com",
                "base_path": "/mcp",
                "is_mcp_connection": "true",
            }
        )
        client = _make_mock_client(
            existing_sps=[existing_sp], existing_connection=existing_conn
        )

        result = mod.ensure_legacy_mcp_connection(
            client,
            mcp_app_name="mcp-ontobricks-10x",
            conn_name="ontobricks_mcp_10x",
            sp_display_name="ontobricks-mcp-connector-10x",
        )

        assert result["action"] == "updated"
        client.service_principal_secrets_proxy.create.assert_called_once()
        client.connections.update.assert_called_once()
        client.connections.create.assert_not_called()

    def test_raises_when_mcp_app_has_no_url(self):
        client = _make_mock_client(app_url="")
        with pytest.raises(RuntimeError, match="has no URL yet"):
            mod.ensure_legacy_mcp_connection(
                client,
                mcp_app_name="mcp-ontobricks-10x",
                conn_name="ontobricks_mcp_10x",
                sp_display_name="ontobricks-mcp-connector-10x",
            )
