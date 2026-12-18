"""Studio Add Entity name check: GET /ontology/entity-import/matches."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from back.core.errors import InfrastructureError
from shared.fastapi.main import app

pytestmark = pytest.mark.unit

CRM = {"classes": [{"name": "Customer", "label": "Client", "emoji": "👥", "dataProperties": []}]}
EMPTY = {"classes": [{"name": "Invoice", "dataProperties": []}]}


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def setup(monkeypatch):
    from api.routers.internal import ontology
    from back.objects.registry import RegistryService

    session = MagicMock()
    session.info = {"name": "Here"}
    session.domain_folder = "here"
    monkeypatch.setattr(ontology, "get_domain", lambda _mgr: session)

    svc = MagicMock()
    svc.list_domain_details_cached.return_value = (
        True, [{"name": "Here"}, {"name": "CRM"}, {"name": "Broken"}, {"name": "Empty"}], "",
    )
    versions = {"CRM": ["2", "1"], "Broken": ["7"], "Empty": []}
    svc.list_versions_sorted.side_effect = lambda name: versions[name]
    monkeypatch.setattr(RegistryService, "from_context", staticmethod(lambda *_a, **_k: svc))

    def load(_domain, _settings, name, version):
        if name == "Broken":
            raise InfrastructureError("source unreadable")
        return (CRM if name == "CRM" else EMPTY), version

    load_mock = AsyncMock(side_effect=load)
    monkeypatch.setattr(ontology, "_load_source_ontology", load_mock)
    return load_mock


def test_returns_the_latest_version_of_each_other_context(client, setup):
    resp = client.get("/ontology/entity-import/matches", params={"name": "customer"})

    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["name"] == "customer"
    assert body["matches"] == [{
        "domain": "CRM", "version": "2", "name": "Customer", "label": "Client",
        "emoji": "👥", "attributes": 0,
    }]
    # The current context and contexts without a version are never loaded.
    loaded = [c.args[2:4] for c in setup.await_args_list]
    assert loaded == [("CRM", "2"), ("Broken", "7")]


def test_a_broken_context_does_not_hide_the_others(client, setup):
    resp = client.get("/ontology/entity-import/matches", params={"name": "Customer"})

    assert resp.status_code == 200
    assert [m["domain"] for m in resp.json()["matches"]] == ["CRM"]


def test_no_name_returns_no_match(client, setup):
    resp = client.get("/ontology/entity-import/matches", params={"name": "  "})

    assert resp.status_code == 200
    assert resp.json()["matches"] == []
