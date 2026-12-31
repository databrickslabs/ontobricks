"""Tests for external dashboard endpoints (/api/v1/domain/dashboards, /api/v1/dashboards/{id}),
class dashboard metadata on /api/v1/domain/classes, and entity-bound dashboards on
/api/v1/digitaltwin/nodes/context.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from back.core.errors import ValidationError
from shared.fastapi.main import app


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


_DASH_URL = "https://adb-123.azuredatabricks.net/embed/dashboardsv3/01ef5a2b?o=123"
_DASH_PARAMS = {
    "customer_id": {"attribute": "__ID__", "pageId": "p1", "widgetId": "w1"}
}

_MOCK_CLASSES = [
    {
        "name": "Customer",
        "uri": "https://example.com/Customer",
        "dashboard": _DASH_URL,
        "dashboardParams": _DASH_PARAMS,
        "dataset": None,
        "bridges": [],
        "actions": [],
    },
    {
        "name": "Order",
        "uri": "https://example.com/Order",
        "dataset": None,
        "bridges": [],
        "actions": [],
    },
]


class TestDomainDashboardsEndpoint:
    def test_requires_domain_name(self, client):
        resp = client.get("/api/v1/domain/dashboards")
        assert resp.status_code == 422

    def test_lists_linked_dashboards(self, client):
        mock_domain = MagicMock()
        mock_domain.domain_folder = "customers"
        mock_domain.info = {"name": "customers"}
        mock_domain.get_classes.return_value = _MOCK_CLASSES

        fake_meta = {
            "id": "01ef5a2b",
            "name": "Customer 360",
            "path": "/Shared/Customer360",
            "embed_url": _DASH_URL,
            "parameters": [{"keyword": "customer_id", "name": "Customer ID"}],
            "datasets": [{"name": "customers_gold", "displayName": "Customers Gold"}],
        }

        with (
            patch(
                "api.routers.dashboards.DigitalTwin.resolve_domain",
                return_value=mock_domain,
            ),
            patch(
                "api.routers.dashboards.get_databricks_host_and_token",
                return_value=("https://adb-123.azuredatabricks.net", "tok"),
            ),
            patch("api.routers.dashboards.DatabricksClient") as mock_dbx,
        ):
            mock_dbx.return_value.get_dashboard_parameters.return_value = fake_meta
            resp = client.get(
                "/api/v1/domain/dashboards", params={"domain_name": "customers"}
            )

        assert resp.status_code == 200
        body = resp.json()
        assert body["success"] is True
        assert body["domain_name"] == "customers"
        assert len(body["dashboards"]) == 1
        item = body["dashboards"][0]
        assert item["class_name"] == "Customer"
        assert item["dashboard_id"] == "01ef5a2b"
        assert item["name"] == "Customer 360"
        assert item["dashboardParams"] == _DASH_PARAMS
        assert item["datasets"][0]["name"] == "customers_gold"

    def test_rejects_non_published_version(self, client):
        with patch(
            "api.routers.dashboards.DigitalTwin.resolve_domain",
            side_effect=ValidationError("Version is not PUBLISHED"),
        ):
            resp = client.get(
                "/api/v1/domain/dashboards",
                params={"domain_name": "customers", "domain_version": "0.1.0"},
            )
        assert resp.status_code == 400


class TestDashboardDetailEndpoint:
    def test_requires_domain_name(self, client):
        resp = client.get("/api/v1/dashboards/01ef5a2b")
        assert resp.status_code == 422

    def test_returns_detail_when_linked(self, client):
        mock_domain = MagicMock()
        mock_domain.get_classes.return_value = _MOCK_CLASSES

        fake_meta = {
            "id": "01ef5a2b",
            "name": "Customer 360",
            "path": "/Shared/Customer360",
            "embed_url": _DASH_URL,
            "parameters": [{"keyword": "customer_id"}],
            "datasets": [{"name": "customers_gold"}],
        }

        with (
            patch(
                "api.routers.dashboards.DigitalTwin.resolve_domain",
                return_value=mock_domain,
            ),
            patch(
                "api.routers.dashboards.get_databricks_host_and_token",
                return_value=("https://adb-123.azuredatabricks.net", "tok"),
            ),
            patch("api.routers.dashboards.DatabricksClient") as mock_dbx,
        ):
            mock_dbx.return_value.get_dashboard_parameters.return_value = fake_meta
            resp = client.get(
                "/api/v1/dashboards/01ef5a2b", params={"domain_name": "customers"}
            )

        assert resp.status_code == 200
        body = resp.json()
        assert body["success"] is True
        assert body["id"] == "01ef5a2b"
        assert body["name"] == "Customer 360"
        assert body["datasets"] == [{"name": "customers_gold"}]

    def test_rejects_unlinked_dashboard(self, client):
        mock_domain = MagicMock()
        mock_domain.get_classes.return_value = _MOCK_CLASSES

        with patch(
            "api.routers.dashboards.DigitalTwin.resolve_domain",
            return_value=mock_domain,
        ):
            resp = client.get(
                "/api/v1/dashboards/unlinked-id", params={"domain_name": "customers"}
            )

        assert resp.status_code == 404


class TestDomainClassesExposesDashboard:
    def test_classes_include_dashboard_and_params(self, client):
        mock_domain = MagicMock()
        mock_domain.domain_folder = "customers"
        mock_domain.info = {"name": "customers"}
        mock_domain.get_classes.return_value = _MOCK_CLASSES

        with patch(
            "api.routers.domains.DigitalTwin.resolve_domain", return_value=mock_domain
        ):
            resp = client.get(
                "/api/v1/domain/classes", params={"domain_name": "customers"}
            )

        assert resp.status_code == 200
        classes = resp.json()["classes"]
        customer = next(c for c in classes if c["name"] == "Customer")
        assert customer["dashboard"] == _DASH_URL
        assert customer["dashboardParams"] == _DASH_PARAMS
        order = next(c for c in classes if c["name"] == "Order")
        assert order.get("dashboard") is None


class TestNodeContextDashboard:
    @pytest.mark.asyncio
    async def test_resolve_context_binds_dashboard_when_requested(self):
        from back.objects.digitaltwin.node.NodeContextService import NodeContextService

        mock_domain = MagicMock()
        mock_domain.domain_folder = "customers"
        mock_domain.info = {"name": "customers"}
        mock_domain.get_classes.return_value = _MOCK_CLASSES

        with (
            patch(
                "back.objects.digitaltwin.node.NodeDashboardService.get_databricks_host_and_token",
                return_value=("", ""),
            ),
        ):
            payload = await NodeContextService.resolve_context(
                mock_domain,
                MagicMock(),
                entity_uri="https://example.com/Customer/C-1042",
                include_dashboard=True,
            )

        assert payload["success"] is True
        dash = payload["dashboard"]
        assert dash is not None
        assert dash["id"] == "01ef5a2b"
        assert (
            dash["embed_url"]
            == "https://adb-123.azuredatabricks.net/embed/dashboardsv3/01ef5a2b?o=123&f_p1~w1=C-1042"
        )

    @pytest.mark.asyncio
    async def test_resolve_context_omits_dashboard_by_default(self):
        from back.objects.digitaltwin.node.NodeContextService import NodeContextService

        mock_domain = MagicMock()
        mock_domain.domain_folder = "customers"
        mock_domain.info = {"name": "customers"}
        mock_domain.get_classes.return_value = _MOCK_CLASSES

        payload = await NodeContextService.resolve_context(
            mock_domain,
            MagicMock(),
            entity_uri="https://example.com/Customer/C-1042",
        )

        assert payload["success"] is True
        assert payload["dashboard"] is None
