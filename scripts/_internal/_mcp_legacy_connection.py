#!/usr/bin/env python3
"""Create or update a Legacy MCP connection in Unity Catalog.

Invoked by ``scripts/deploy.sh`` when ``ONTOBRICKS_MCP_LEGACY=true``.

In Databricks One (``/one/tools/connections``), a **Legacy** MCP connector is
a Unity Catalog HTTP connection with ``is_mcp_connection = "true"`` that is
**not** registered as a Unity Gateway MCP Service.  This script automates the
setup documented in ``docs/mcp.md``:

1. Resolve the deployed MCP app URL and workspace OIDC token endpoint.
2. Create (or reuse) a dedicated Databricks Service Principal for OAuth M2M.
3. Grant that Service Principal ``CAN_USE`` on the MCP Databricks App.
4. Create (or update, if the app URL changed) the Unity Catalog HTTP
   connection with ``is_mcp_connection = "true"``.
5. Grant ``USE_CONNECTION`` on the connection to ``account users`` (or
   ``MCP_LEGACY_GRANT_PRINCIPAL``).

OAuth secrets are passed directly to the Unity Catalog API and are never
printed or written to disk.
"""

from __future__ import annotations

import os
import re
import sys
from typing import Any, Mapping
from urllib.parse import urlsplit

_TRUTHY = frozenset({"1", "true", "yes"})


def is_legacy_mcp_enabled(env: Mapping[str, str] | None = None) -> bool:
    """Return True when ``ONTOBRICKS_MCP_LEGACY`` enables legacy MCP mode."""
    source = os.environ if env is None else env
    return source.get("ONTOBRICKS_MCP_LEGACY", "").strip().lower() in _TRUTHY


def _sanitize_uc_slug(value: str) -> str:
    slug = re.sub(r"[^a-zA-Z0-9]+", "_", value.strip()).strip("_").lower()
    return slug or "default"


def default_connection_name(instance_id: str, mcp_app_name: str) -> str:
    """Derive a valid Unity Catalog HTTP connection name."""
    raw = instance_id.strip() or mcp_app_name.strip()
    return f"ontobricks_mcp_{_sanitize_uc_slug(raw)}"


def default_sp_display_name(instance_id: str, mcp_app_name: str) -> str:
    """Derive the display name for the dedicated OAuth M2M Service Principal."""
    raw = instance_id.strip() or mcp_app_name.strip()
    slug = re.sub(r"[^a-zA-Z0-9-]+", "-", raw).strip("-").lower() or "default"
    return f"ontobricks-mcp-connector-{slug}"


def _normalize_https_origin(url: str) -> str:
    parsed = urlsplit(url.strip())
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}"
    cleaned = url.strip().rstrip("/")
    return cleaned if cleaned.startswith("https://") else f"https://{cleaned}"


def ensure_connector_sp(client: Any, display_name: str) -> tuple[str, str]:
    """Return ``(sp_id, application_id)`` for the dedicated connector SP."""
    escaped = display_name.replace("\\", "\\\\").replace('"', '\\"')
    existing = list(
        client.service_principals.list(filter=f'displayName eq "{escaped}"')
    )
    for sp in existing:
        if getattr(sp, "display_name", None) == display_name:
            sp_id = str(sp.id)
            app_id = str(sp.application_id)
            if sp_id and app_id:
                return sp_id, app_id

    created = client.service_principals.create(display_name=display_name)
    return str(created.id), str(created.application_id)


def grant_sp_can_use_mcp_app(
    client: Any, mcp_app_name: str, application_id: str
) -> None:
    """Grant the dedicated connector SP ``CAN_USE`` on the MCP app."""
    from databricks.sdk.service.apps import (
        AppAccessControlRequest,
        AppPermissionLevel,
    )

    client.apps.update_permissions(
        app_name=mcp_app_name,
        access_control_list=[
            AppAccessControlRequest(
                service_principal_name=application_id,
                permission_level=AppPermissionLevel.CAN_USE,
            )
        ],
    )


def grant_sp_can_manage_main_app(
    client: Any, app_name: str, application_id: str
) -> None:
    """Grant the dedicated connector SP ``CAN_MANAGE`` on the main UI app.

    OAuth M2M Unity Catalog HTTP connections authenticate as the connector SP
    (not the end user). Granting ``CAN_MANAGE`` on the main app lets
    ``PermissionService`` resolve the connector SP as an app admin so it can
    query all published, API/MCP-enabled domains without manual per-domain Team
    entries.
    """
    from databricks.sdk.service.apps import (
        AppAccessControlRequest,
        AppPermissionLevel,
    )

    client.apps.update_permissions(
        app_name=app_name,
        access_control_list=[
            AppAccessControlRequest(
                service_principal_name=application_id,
                permission_level=AppPermissionLevel.CAN_MANAGE,
            )
        ],
    )


def _connection_exists(client: Any, conn_name: str) -> Any | None:
    from databricks.sdk.errors import NotFound, ResourceDoesNotExist

    try:
        return client.connections.get(conn_name)
    except (NotFound, ResourceDoesNotExist):
        return None


def ensure_legacy_mcp_connection(
    client: Any,
    *,
    mcp_app_name: str,
    conn_name: str,
    sp_display_name: str,
    app_name: str = "",
    grant_principal: str = "account users",
) -> dict[str, Any]:
    """Create or update the Legacy MCP Unity Catalog HTTP connection."""
    from databricks.sdk.service.catalog import (
        ConnectionType,
        PermissionsChange,
        Privilege,
        SecurableType,
    )

    app_info = client.apps.get(mcp_app_name)
    app_url = getattr(app_info, "url", None) or ""
    if not app_url:
        raise RuntimeError(
            f"MCP app '{mcp_app_name}' has no URL yet — ensure it is deployed and started."
        )

    workspace_host = getattr(client.config, "host", None) or ""
    if not workspace_host:
        raise RuntimeError("Databricks workspace host could not be resolved from client config.")

    mcp_host_url = _normalize_https_origin(app_url)
    token_endpoint = f"{_normalize_https_origin(workspace_host)}/oidc/v1/token"

    sp_id, client_id = ensure_connector_sp(client, sp_display_name)
    grant_sp_can_use_mcp_app(client, mcp_app_name, client_id)
    if app_name:
        grant_sp_can_manage_main_app(client, app_name, client_id)

    existing = _connection_exists(client, conn_name)
    existing_opts = (getattr(existing, "options", None) or {}) if existing is not None else {}

    if (
        existing is not None
        and existing_opts.get("host") == mcp_host_url
        and str(existing_opts.get("is_mcp_connection", "")).lower() == "true"
        and existing_opts.get("base_path") == "/mcp"
    ):
        action = "unchanged"
    else:
        secret_resp = client.service_principal_secrets_proxy.create(
            service_principal_id=sp_id
        )
        secret_value = getattr(secret_resp, "secret", None) or ""
        if not secret_value:
            raise RuntimeError(
                f"Failed to mint OAuth secret for service principal '{sp_display_name}' ({sp_id})."
            )

        options = {
            "host": mcp_host_url,
            "port": "443",
            "base_path": "/mcp",
            "is_mcp_connection": "true",
            "client_id": client_id,
            "client_secret": secret_value,
            "oauth_scope": "all-apis",
            "token_endpoint": token_endpoint,
        }

        if existing is None:
            client.connections.create(
                name=conn_name,
                connection_type=ConnectionType.HTTP,
                options=options,
                comment=f"Legacy MCP connection for OntoBricks ({mcp_app_name})",
            )
            action = "created"
        else:
            client.connections.update(name=conn_name, options=options)
            action = "updated"

    if grant_principal:
        client.grants.update(
            securable_type=SecurableType.CONNECTION.value,
            full_name=conn_name,
            changes=[
                PermissionsChange(
                    principal=grant_principal,
                    add=[Privilege.USE_CONNECTION],
                )
            ],
        )

    return {
        "action": action,
        "connection_name": conn_name,
        "mcp_url": f"{mcp_host_url}/mcp",
        "sp_display_name": sp_display_name,
        "sp_application_id": client_id,
        "grant_principal": grant_principal,
    }


def main() -> int:
    if not is_legacy_mcp_enabled():
        print("ONTOBRICKS_MCP_LEGACY is not enabled — skipping.")
        return 0

    mcp_app_name = os.environ.get("MCP_APP_NAME", "").strip()
    if not mcp_app_name:
        sys.exit("ERROR: MCP_APP_NAME is not set (see scripts/deploy.config.sh)")

    app_name = os.environ.get("APP_NAME", "").strip()
    instance_id = os.environ.get("INSTANCE_ID", "").strip()
    conn_name = (
        os.environ.get("MCP_LEGACY_CONNECTION_NAME", "").strip()
        or default_connection_name(instance_id, mcp_app_name)
    )
    sp_display_name = (
        os.environ.get("MCP_LEGACY_SP_NAME", "").strip()
        or default_sp_display_name(instance_id, mcp_app_name)
    )
    grant_principal = (
        os.environ.get("MCP_LEGACY_GRANT_PRINCIPAL", "account users").strip()
    )

    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    result = ensure_legacy_mcp_connection(
        client,
        mcp_app_name=mcp_app_name,
        app_name=app_name,
        conn_name=conn_name,
        sp_display_name=sp_display_name,
        grant_principal=grant_principal,
    )
    print(
        f"Legacy MCP connection '{result['connection_name']}' {result['action']} "
        f"-> {result['mcp_url']} (SP: {result['sp_display_name']}, "
        f"USE_CONNECTION granted to '{result['grant_principal']}')"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
