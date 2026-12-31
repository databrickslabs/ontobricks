"""Standard vocabularies (#287) on the entity-import API."""

from unittest.mock import MagicMock

import pytest
import requests
from fastapi.testclient import TestClient

from shared.fastapi.main import app
from tests.fixtures.vocabularies import VOCABULARY_FILES

pytestmark = pytest.mark.unit


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def session(monkeypatch, domain_session):
    from api.routers.internal import ontology

    domain_session.ontology.update(
        {"name": "t", "base_uri": "http://test.org/o#", "classes": [], "properties": []}
    )
    monkeypatch.setattr(ontology, "get_domain", lambda _mgr: domain_session)
    return domain_session


def _upload(client, vocabulary_id):
    return client.post(
        f"/ontology/entity-import/vocabularies/{vocabulary_id}/upload",
        files={"file": (f"{vocabulary_id}.ttl", VOCABULARY_FILES[vocabulary_id].encode())},
    )


def test_sources_lists_the_vocabularies_without_the_registry(client, monkeypatch):
    from back.objects.registry import RegistryService

    monkeypatch.setattr(
        RegistryService, "from_context", MagicMock(side_effect=AssertionError("registry"))
    )
    body = client.get("/ontology/entity-import/sources").json()
    assert body["success"] is True
    assert [(s["id"], s["available"]) for s in body["sources"]] == [
        ("skos", False),
        ("dcterms", False),
        ("provo", False),
    ]


def test_upload_makes_the_vocabulary_available_in_this_session_only(client, session):
    resp = _upload(client, "skos")
    assert resp.status_code == 200
    assert resp.json()["source"]["available"] is True
    assert client.get("/ontology/entity-import/sources").json()["sources"][0]["available"] is True
    other = TestClient(app).get("/ontology/entity-import/sources").json()
    assert other["sources"][0]["available"] is False


def test_upload_of_a_wrong_file_is_400_and_loads_nothing(client, session):
    resp = client.post(
        "/ontology/entity-import/vocabularies/skos/upload",
        files={"file": ("skos.ttl", VOCABULARY_FILES["provo"].encode())},
    )
    assert resp.status_code == 400
    assert "not SKOS" in resp.json()["message"]
    assert client.get("/ontology/entity-import/sources").json()["sources"][0]["available"] is False


def test_fetch_failure_is_502_and_suggests_the_upload(client, session, monkeypatch):
    monkeypatch.setattr(requests, "get", MagicMock(side_effect=requests.ConnectionError("offline")))
    resp = client.post("/ontology/entity-import/vocabularies/skos/fetch")
    assert resp.status_code == 502
    assert "upload it instead" in resp.json()["message"]


def test_catalog_before_loading_is_400(client, session):
    resp = client.get("/ontology/entity-import/vocabularies/skos/catalog")
    assert resp.status_code == 400
    assert "not loaded" in resp.json()["message"]


def test_catalog_returns_entities_relationships_properties_and_prefixes(client, session):
    _upload(client, "skos")
    resp = client.get("/ontology/entity-import/vocabularies/skos/catalog")
    assert resp.status_code == 200
    body = resp.json()
    assert body["vocabulary"] == "skos"
    assert body["prefixes"] == {"skos": "http://www.w3.org/2004/02/skos/core#"}
    assert {"Concept", "ConceptScheme"} <= {e["name"] for e in body["entities"]}
    assert "broader" in {p["name"] for p in body["properties"]}
    assert body["source"]["available"] is True


def test_unknown_vocabulary_is_404(client, session):
    resp = client.get("/ontology/entity-import/vocabularies/xsd/catalog")
    assert resp.status_code == 404
    assert "Unknown standard vocabulary" in resp.json()["message"]


def test_post_copies_vocabulary_terms(client, session):
    _upload(client, "dcterms")
    resp = client.post(
        "/ontology/entity-import",
        json={
            "vocabulary": "dcterms",
            "entities": ["Agent"],
            "properties": ["creator"],
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["imported"] == ["Agent"] and body["relationships"] == ["creator"]
    uris = {c["name"]: c["uri"] for c in session.get_classes()}
    assert uris["Agent"] == "http://purl.org/dc/terms/Agent"


def test_post_refuses_link_for_a_vocabulary(client, session):
    _upload(client, "skos")
    resp = client.post("/ontology/entity-import", json={"vocabulary": "skos", "links": ["Concept"]})
    assert resp.status_code == 400
    assert "only be copied" in resp.json()["message"]


def test_post_without_vocabulary_still_requires_a_context(client, session):
    resp = client.post("/ontology/entity-import", json={"entities": ["Concept"]})
    assert resp.status_code == 400
    assert "source context" in resp.json()["message"]
