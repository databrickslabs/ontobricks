"""Bundled standard vocabularies (#287) on the entity-import API."""

from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from back.objects.ontology import VocabularyCatalogService
from shared.fastapi.main import app

pytestmark = pytest.mark.unit


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def session(monkeypatch, domain_session):
    from api.routers.internal import ontology

    VocabularyCatalogService.clear_cache()
    domain_session.ontology.update(
        {"name": "t", "base_uri": "http://test.org/o#", "classes": [], "properties": []}
    )
    monkeypatch.setattr(ontology, "get_domain", lambda _mgr: domain_session)
    return domain_session


def test_sources_lists_bundled_vocabularies_without_the_registry(client, monkeypatch):
    from back.objects.registry import RegistryService

    monkeypatch.setattr(
        RegistryService, "from_context", MagicMock(side_effect=AssertionError("registry"))
    )
    resp = client.get("/ontology/entity-import/sources")
    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert [(s["id"], s["badge"], s["read_only"], s["versioned"]) for s in body["sources"]] == [
        ("skos", "Bundled standard", True, False),
        ("dcterms", "Bundled standard", True, False),
        ("provo", "Bundled standard", True, False),
    ]
    assert set(body["sources"][0]) == {
        "id",
        "kind",
        "label",
        "title",
        "description",
        "namespace",
        "prefix",
        "version",
        "source_url",
        "license",
        "badge",
        "read_only",
        "versioned",
    }


def test_catalog_returns_entities_relationships_properties_and_prefixes(client, session):
    resp = client.get("/ontology/entity-import/vocabularies/skos/catalog")
    assert resp.status_code == 200
    body = resp.json()
    assert body["vocabulary"] == "skos"
    assert body["prefixes"] == {"skos": "http://www.w3.org/2004/02/skos/core#"}
    assert {"Concept", "ConceptScheme"} <= {e["name"] for e in body["entities"]}
    assert "broader" in {p["name"] for p in body["properties"]}
    assert body["source"]["version"] == "2009-08-18"


def test_unknown_vocabulary_is_404(client, session):
    resp = client.get("/ontology/entity-import/vocabularies/xsd/catalog")
    assert resp.status_code == 404
    assert "Unknown standard vocabulary" in resp.json()["message"]


def test_missing_asset_is_502_without_a_file_system_path(client, session, tmp_path, monkeypatch):
    monkeypatch.setattr(VocabularyCatalogService, "resource_dir", tmp_path)
    resp = client.get("/ontology/entity-import/vocabularies/provo/catalog")
    assert resp.status_code == 502
    assert str(tmp_path) not in resp.text


def test_post_copies_vocabulary_terms(client, session):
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
    resp = client.post("/ontology/entity-import", json={"vocabulary": "skos", "links": ["Concept"]})
    assert resp.status_code == 400
    assert "only be copied" in resp.json()["message"]


def test_post_without_vocabulary_still_requires_a_context(client, session):
    resp = client.post("/ontology/entity-import", json={"entities": ["Concept"]})
    assert resp.status_code == 400
    assert "source context" in resp.json()["message"]
