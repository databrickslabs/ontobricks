"""Dashboard MCP tool registration for the OntoBricks server."""

from __future__ import annotations

from typing import Optional

from fastmcp import FastMCP

from server import http_client as _http
from server.constants import API_V1_DOMAIN_DASHBOARDS
from server.session import MCPServerSession


def register_dashboard_tools(mcp: FastMCP, session: MCPServerSession) -> None:
    """Register dashboard discovery tools on *mcp*."""

    @mcp.tool()
    @_http.http_errors_as_text("list the domain dashboards")
    async def list_dashboards(domain_name: Optional[str] = None) -> str:
        """List Databricks AI/BI dashboards linked to ontology classes in a domain.

        Uses ``GET /api/v1/domain/dashboards``. Returns each linked class,
        dashboard ID, embed URL, parameters, and linked datasets.

        Args:
            domain_name: Registry domain name, or omit to use the selected one.
        """
        blocked = await session.require_domain("list_dashboards", domain_name)
        if blocked:
            return blocked

        params = session.domain_params()
        async with session.client() as client:
            data = await _http._get(client, API_V1_DOMAIN_DASHBOARDS, params=params)

        if not data.get("success"):
            return data.get("message", "Could not list dashboards.")

        dashboards = data.get("dashboards") or []
        dname = data.get("domain_name") or params.get("domain_name", "")
        if not dashboards:
            return f"No dashboards linked to classes in '{dname}'."

        lines = [f"Dashboards — {dname}", "=" * 40, ""]
        for d in dashboards:
            cls_name = d.get("class_name", "")
            dash_name = d.get("name") or d.get("dashboard_id") or "Dashboard"
            embed_url = d.get("embed_url") or d.get("base_url") or ""
            lines.append(f"  • {cls_name} → {dash_name}")
            if embed_url:
                lines.append(f"    Embed URL: {embed_url}")
            param_names = [
                p.get("keyword") or p.get("name", "")
                for p in (d.get("parameters") or [])
                if p.get("keyword") or p.get("name")
            ]
            if param_names:
                lines.append(f"    Parameters: {', '.join(param_names)}")
            ds_names = [
                ds.get("displayName") or ds.get("name", "")
                for ds in (d.get("datasets") or [])
                if isinstance(ds, dict) and (ds.get("displayName") or ds.get("name"))
            ]
            if ds_names:
                lines.append(f"    Datasets: {', '.join(ds_names)}")
        return "\n".join(lines)
