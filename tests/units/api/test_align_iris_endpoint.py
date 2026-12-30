"""Studio action: POST /ontology/align-iris re-homes IRIs under the Base URI."""

import pytest
from fastapi.testclient import TestClient

from shared.fastapi.main import app

pytestmark = pytest.mark.unit

BASE = "https://ontology.databricks.com/Finance#"
LEGACY = "https://ontobricks.com/ontology#"


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def session(domain_session, monkeypatch):
    from api.routers.internal import ontology

    domain_session.ontology.update(
        {
            "base_uri": BASE,
            "classes": [{"name": "Payment", "uri": f"{LEGACY}Payment"}],
            "properties": [],
        }
    )
    monkeypatch.setattr(domain_session, "save", lambda: None)
    monkeypatch.setattr(ontology, "get_domain", lambda _mgr: domain_session)
    return domain_session


def test_dry_run_reports_without_changing(client, session):
    resp = client.post("/ontology/align-iris", json={"dry_run": True})
    assert resp.status_code == 200
    assert resp.json()["classes"] == 1 and resp.json()["dry_run"] is True
    assert session.ontology["classes"][0]["uri"] == f"{LEGACY}Payment"


def test_apply_moves_the_class_under_the_base(client, session):
    resp = client.post("/ontology/align-iris", json={})
    assert resp.status_code == 200
    assert resp.json()["renamed"] == 1
    assert session.ontology["classes"][0]["uri"] == f"{BASE}Payment"


def test_missing_base_uri_is_a_client_error(client, session):
    session.ontology["base_uri"] = ""
    assert client.post("/ontology/align-iris", json={}).status_code == 400
