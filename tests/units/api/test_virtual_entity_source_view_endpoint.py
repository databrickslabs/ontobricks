"""Studio read-only view of a virtual entity: GET /ontology/entity-import/source-entity."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from shared.fastapi.main import app

pytestmark = pytest.mark.unit

SRC_URI = "http://src.org/onto#Customer"
SOURCE = {
    "base_uri": "http://src.org/onto#",
    "classes": [
        {"name": "Customer", "uri": SRC_URI, "parent": "",
         "dataProperties": [{"name": "email", "uri": "http://src.org/onto#email"}],
         "bridges": [{"domain": "Ops", "class": "Client"}]},
    ],
    "constraints": [
        {"className": "Customer", "type": "disjointWith", "disjointClasses": ["Order"]},
    ],
}


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def domain(monkeypatch):
    from api.routers.internal import ontology

    session = MagicMock()
    session.get_classes.return_value = [
        {"name": "Customer", "uri": "http://tgt.org/onto#Customer", "reference": True,
         "importedFrom": {"domain": "Sales", "version": "3", "uri": SRC_URI}, "dataProperties": []},
        {"name": "Address", "uri": "http://tgt.org/onto#Address", "dataProperties": []},
    ]
    monkeypatch.setattr(ontology, "get_domain", lambda _mgr: session)
    return session


def test_returns_the_source_content_of_a_virtual_entity(client, domain, monkeypatch):
    from api.routers.internal import ontology

    load = AsyncMock(return_value=(SOURCE, "3"))
    monkeypatch.setattr(ontology, "_load_source_ontology", load)

    resp = client.get("/ontology/entity-import/source-entity", params={"name": "Customer"})

    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["domain"] == "Sales"
    assert body["version"] == "3"
    assert [a["name"] for a in body["entity"]["dataProperties"]] == ["email"]
    assert body["entity"]["bridges"] == [{"domain": "Ops", "class": "Client"}]
    assert body["constraints"][0]["disjointClasses"] == ["Order"]
    load.assert_awaited_once()
    assert load.await_args.args[2:4] == ("Sales", "3")


def test_a_local_entity_has_no_source_view(client, domain):
    resp = client.get("/ontology/entity-import/source-entity", params={"name": "Address"})
    assert resp.status_code == 400


def test_an_unknown_entity_is_not_found(client, domain):
    resp = client.get("/ontology/entity-import/source-entity", params={"name": "Ghost"})
    assert resp.status_code == 404
