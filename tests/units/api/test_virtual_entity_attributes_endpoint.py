"""Explorer "Retrieve attributes" endpoint for virtual (reference) entities."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from shared.fastapi.main import app

pytestmark = pytest.mark.unit

IRI = "http://src.org/onto/Client/42"


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def dtwin_router(monkeypatch):
    from api.routers.internal import dtwin

    domain = MagicMock()
    monkeypatch.setattr(dtwin, "get_domain", lambda _session_mgr: domain)
    return dtwin


def test_returns_the_attributes_of_the_source_context(client, dtwin_router, monkeypatch):
    fetch = AsyncMock(
        return_value={
            "success": True,
            "entity_uri": IRI,
            "domain": "Sales",
            "class_name": "Client",
            "attributes": {"city": "Paris"},
            "message": "",
        }
    )
    monkeypatch.setattr(dtwin_router.VirtualEntityService, "fetch_attributes", fetch)

    resp = client.get("/dtwin/nodes/virtual-entity-attributes", params={"entity_uri": IRI})

    assert resp.status_code == 200
    assert resp.json()["attributes"] == {"city": "Paris"}
    assert fetch.call_args.kwargs["entity_uri"] == IRI
    assert callable(fetch.call_args.kwargs["authorize"])


def test_authorize_checks_the_role_on_the_source_context(client, dtwin_router, monkeypatch):
    seen = []
    monkeypatch.setattr(
        dtwin_router,
        "assert_other_domain_graph_read",
        lambda _request, name, _settings: seen.append(name),
    )

    async def fake_fetch(_domain, _settings, _session_mgr, *, entity_uri, authorize):
        authorize("Sales")
        return {"success": True, "attributes": {}}

    monkeypatch.setattr(dtwin_router.VirtualEntityService, "fetch_attributes", fake_fetch)

    resp = client.get("/dtwin/nodes/virtual-entity-attributes", params={"entity_uri": IRI})

    assert resp.status_code == 200
    assert seen == ["Sales"]


def test_local_entity_is_not_found(client, dtwin_router):
    dtwin_router.get_domain = lambda _session_mgr: MagicMock(get_classes=lambda: [])

    resp = client.get("/dtwin/nodes/virtual-entity-attributes", params={"entity_uri": IRI})

    assert resp.status_code == 404
