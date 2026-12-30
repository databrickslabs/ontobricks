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
    from back.objects.registry import read_version_selection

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

    loaded = []

    def load(_svc, name, version):
        loaded.append((name, version))
        if name == "Broken":
            return (False, {}, "source unreadable")
        return (True, CRM if name == "CRM" else EMPTY, "")

    monkeypatch.setattr(read_version_selection, "load_pinned_ontology", load)
    return loaded


def test_returns_all_matching_versions_of_each_other_context(client, setup):
    resp = client.get("/ontology/entity-import/matches", params={"name": "customer"})

    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["name"] == "customer"
    assert body["matches"] == [
        {
            "domain": "CRM", "version": "2", "name": "Customer", "label": "Client",
            "emoji": "👥", "attributes": 0,
        },
        {
            "domain": "CRM", "version": "1", "name": "Customer", "label": "Client",
            "emoji": "👥", "attributes": 0,
        },
    ]
    # The current context and contexts without a version are never loaded.
    assert sorted(setup) == [("Broken", "7"), ("CRM", "1"), ("CRM", "2")]


def test_a_broken_context_does_not_hide_the_others(client, setup):
    resp = client.get("/ontology/entity-import/matches", params={"name": "Customer"})

    assert resp.status_code == 200
    assert [(m["domain"], m["version"]) for m in resp.json()["matches"]] == [
        ("CRM", "2"),
        ("CRM", "1"),
    ]


def test_no_name_returns_no_match(client, setup):
    resp = client.get("/ontology/entity-import/matches", params={"name": "  "})

    assert resp.status_code == 200
    assert resp.json()["matches"] == []
