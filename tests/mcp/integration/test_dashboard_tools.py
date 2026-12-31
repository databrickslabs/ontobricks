"""Dashboards on the MCP surface (#264), through the in-process server."""

import pytest

from .test_dataset_context_tools import _text, dataset_mcp  # noqa: F401

DASHBOARDS = "/api/v1/domain/dashboards"
CONTEXT = "/api/v1/digitaltwin/nodes/context"
EMBED = "https://h.com/embed/dashboardsv3/01ef?o=1"
URI = "http://x/Customer/CUST001"

pytestmark = [pytest.mark.mcp, pytest.mark.asyncio]


async def _select(mcp):
    mcp.configure_selected_domain()
    await mcp.call("select_domain", domain_name="sales")


async def test_list_dashboards_formats_and_scopes_to_the_domain(dataset_mcp):  # noqa: F811
    await _select(dataset_mcp)
    dataset_mcp.route(
        DASHBOARDS,
        {
            "success": True,
            "domain_name": "sales",
            "dashboards": [
                {
                    "class_name": "Customer",
                    "dashboard_id": "01ef",
                    "name": "Customer 360",
                    "embed_url": EMBED,
                    "parameters": [{"keyword": "cid"}],
                    "datasets": [{"name": "d1", "displayName": "Orders"}],
                }
            ],
        },
    )
    text = _text(await dataset_mcp.call("list_dashboards"))
    assert "Customer → Customer 360" in text
    assert f"Embed URL: {EMBED}" in text
    assert "Parameters: cid" in text
    assert "Datasets: Orders" in text
    (request,) = dataset_mcp.requests_to(DASHBOARDS)
    assert request.url.params["domain_name"] == "sales"


async def test_list_dashboards_empty(dataset_mcp):  # noqa: F811
    await _select(dataset_mcp)
    dataset_mcp.route(
        DASHBOARDS, {"success": True, "domain_name": "sales", "dashboards": []}
    )
    text = _text(await dataset_mcp.call("list_dashboards"))
    assert "No dashboards linked to classes in 'sales'" in text


async def test_list_dashboards_without_a_domain_sends_nothing(dataset_mcp):  # noqa: F811
    dataset_mcp.route("/api/v1/domains", {"success": True, "domains": []})
    await dataset_mcp.call("list_dashboards")
    assert dataset_mcp.requests_to(DASHBOARDS) == []


@pytest.mark.parametrize("include", [True, False])
async def test_entity_context_forwards_flag_and_renders(dataset_mcp, include):  # noqa: F811
    await _select(dataset_mcp)
    payload = {"success": True, "entity_uri": URI, "class_name": "Customer"}
    if include:
        payload["dashboard"] = {"id": "01ef", "name": "Customer 360", "embed_url": EMBED}
    dataset_mcp.route(CONTEXT, payload)
    text = _text(
        await dataset_mcp.call(
            "get_entity_context", entity_uri=URI, include_dashboard=include
        )
    )
    (request,) = dataset_mcp.requests_to(CONTEXT)
    assert request.url.params["include_dashboard"] == str(include).lower()
    assert ("Dashboard: Customer 360" in text) is include
    assert (EMBED in text) is include


async def test_class_context_block_mentions_the_dashboard(dataset_mcp):  # noqa: F811
    from server.formatting import _format_class_context_block

    text = _format_class_context_block("C-1", {"name": "Customer", "dashboard": EMBED})
    assert f"Dashboard: {EMBED}" in text
    assert "include_dashboard=True" in text
