"""GET /semantic/entities: the entities of every context the caller can see."""

from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from api.routers.internal import semantic as module
from shared.fastapi.main import app

pytestmark = pytest.mark.unit

ROWS = [
    {"name": name, "version": "1", "status": "DRAFT", "ontology": {"classes": [{"name": "Customer"}]}}
    for name in ("sales", "secret", ".hidden")
]


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def registry(monkeypatch, domain_session):
    domain_session.domain_folder = "sales"
    calls = []

    def _list(version_mode="published", folders=None):
        calls.append(version_mode)
        return True, ROWS, ""

    service = SimpleNamespace(
        cfg=SimpleNamespace(is_configured=True),
        store=SimpleNamespace(list_ontologies=_list),
        calls=calls,
    )
    monkeypatch.setattr(module, "get_domain", lambda _mgr: domain_session)
    monkeypatch.setattr(module.RegistryService, "from_context", lambda *_a: service)
    return service


def test_lists_the_entities_and_skips_hidden_folders(client, registry):
    body = client.get("/semantic/entities").json()
    assert body["success"] is True
    assert body["current_context"] == "sales"
    assert body["version_mode"] == "published"
    assert registry.calls == ["published"]
    assert [c["name"] for c in body["contexts"]] == ["sales", "secret"]
    assert body["entities"][0]["contexts"] == ["sales", "secret"]


def test_version_filter_accepts_latest_all_and_rejects_invalid(client, registry):
    assert client.get("/semantic/entities?version=latest").status_code == 200
    assert client.get("/semantic/entities?version=all").status_code == 200
    assert registry.calls == ["latest", "all"]
    assert client.get("/semantic/entities?version=bogus").status_code == 400


def test_all_versions_groups_by_context(client, registry):
    multi = [
        {"name": "sales", "version": "2.0", "status": "DRAFT", "ontology": {"classes": [{"name": "Customer"}, {"name": "Order"}]}},
        {"name": "sales", "version": "1.0", "status": "PUBLISHED", "ontology": {"classes": [{"name": "Customer"}]}},
    ]
    registry.store.list_ontologies = lambda version_mode="published", folders=None: (True, multi, "")
    body = client.get("/semantic/entities?version=all").json()
    assert len(body["contexts"]) == 1
    assert body["contexts"][0]["name"] == "sales"
    assert body["contexts"][0]["version_count"] == 2
    assert body["contexts"][0]["entity_count"] == 2
    assert len(body["contexts"][0]["versions"]) == 2


def test_contexts_without_a_role_are_left_out(client, registry, monkeypatch):
    monkeypatch.setattr(
        module, "filter_visible_domains", lambda _r, _m, _s, rows: [r for r in rows if r["name"] != "secret"]
    )
    resp = client.get("/semantic/entities")
    assert resp.status_code == 200
    assert "secret" not in resp.text


def test_registry_failures_are_reported(client, registry):
    registry.store.list_ontologies = lambda version_mode="published", folders=None: (False, [], "down")
    assert client.get("/semantic/entities").status_code >= 500
    registry.cfg.is_configured = False
    assert client.get("/semantic/entities").status_code == 400
