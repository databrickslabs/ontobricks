"""GET /ontology/bridges/inherited: bridges reference classes inherit from their source."""

import pytest
from fastapi.testclient import TestClient

from shared.fastapi.main import app

pytestmark = pytest.mark.unit


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def session(domain_session, monkeypatch):
    from api.routers.internal import ontology

    domain_session.ontology["classes"] = [
        {"name": "Customer", "reference": True},
        {"name": "Contract"},
    ]
    monkeypatch.setattr(ontology, "get_domain", lambda _mgr: domain_session)
    return domain_session


def test_returns_the_per_class_inherited_bridges(client, session, monkeypatch):
    from back.objects.digitaltwin import NodeBridgeRegistry

    bridges = [{"target_domain": "crm", "target_class_name": "Account"}]
    seen = {}

    def _for_classes(classes, current_domain, **_kw):
        seen["names"] = [c["name"] for c in classes]
        return {"Customer": bridges}

    monkeypatch.setattr(NodeBridgeRegistry, "for_classes", staticmethod(_for_classes))

    resp = client.get("/ontology/bridges/inherited")

    assert resp.status_code == 200
    assert resp.json() == {"success": True, "classes": {"Customer": bridges}}
    assert seen["names"] == ["Customer", "Contract"]


def test_failure_is_reported_not_swallowed(client, session, monkeypatch):
    from back.objects.digitaltwin import NodeBridgeRegistry

    def _boom(*_a, **_kw):
        raise RuntimeError("registry down")

    monkeypatch.setattr(NodeBridgeRegistry, "for_classes", staticmethod(_boom))

    assert client.get("/ontology/bridges/inherited").status_code >= 400
