"""Code lists (#364) on the internal API."""

import pytest
from fastapi.testclient import TestClient

from api.routers.internal import code_lists as module
from back.objects.ontology.CodeList import CodeList
from shared.fastapi.main import app

pytestmark = pytest.mark.unit

BASE = "http://test.org/ontology#"
GLOBAL_BASE = "https://global.example.org"
STATUS = BASE + "CodeList/Order_status"


@pytest.fixture
def client():
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture
def session(monkeypatch, domain_session):
    domain_session.ontology.update(
        {
            "name": "Sales",
            "base_uri": BASE,
            "classes": [
                {
                    "name": "Order",
                    "uri": BASE + "Order",
                    "dataProperties": [
                        {"name": "status", "uri": BASE + "status", "codeListUri": STATUS}
                    ],
                }
            ],
            "properties": [],
        }
    )
    domain_session.code_lists = [
        CodeList.normalize(
            {"uri": STATUS, "label": "Order status", "concepts": [{"label": "Open", "notation": "O"}]},
            base_uri=BASE,
        )
    ]
    monkeypatch.setattr(module, "get_domain", lambda _mgr: domain_session)
    monkeypatch.setattr(module, "resolve_default_base_uri", lambda _d, _s: GLOBAL_BASE)
    return domain_session


def test_list_reports_usage(client, session):
    body = client.get("/ontology/code-lists/list").json()
    assert body["success"] is True
    assert body["code_lists"][0]["used_by"] == ["Order.status"]


def test_save_creates_a_list_from_global_base_uri(client, session):
    resp = client.post(
        "/ontology/code-lists/save",
        json={"code_list": {"label": "Colours", "concepts": [{"label": "Red", "notation": "R"}]}},
    )
    assert resp.status_code == 200
    assert resp.json()["code_list"]["uri"] == GLOBAL_BASE + "#CodeList/Colours"
    assert len(session.code_lists) == 2


def test_save_creates_a_list_with_custom_uri_and_rejects_duplicate(client, session):
    custom = "https://custom.example.org/lists/priority"
    first = client.post(
        "/ontology/code-lists/save",
        json={"code_list": {"uri": custom, "label": "Priority"}, "create": True},
    )
    assert first.status_code == 200
    assert first.json()["code_list"]["uri"] == custom
    dup = client.post(
        "/ontology/code-lists/save",
        json={"code_list": {"uri": custom, "label": "Priority 2"}, "create": True},
    )
    assert dup.status_code == 409


def test_saving_a_duplicate_new_list_is_a_conflict(client, session):
    client.post("/ontology/code-lists/save", json={"code_list": {"label": "Colours"}})
    resp = client.post("/ontology/code-lists/save", json={"code_list": {"label": "Colours"}})
    assert resp.status_code == 409


def test_saving_an_invalid_list_is_a_bad_request(client, session):
    resp = client.post(
        "/ontology/code-lists/save", json={"code_list": {"uri": STATUS, "label": ""}}
    )
    assert resp.status_code == 400


def test_delete_in_use_is_refused_with_409(client, session):
    resp = client.post("/ontology/code-lists/delete", json={"uri": STATUS})
    assert resp.status_code == 409
    assert "Order.status" in resp.json().get("message", resp.text)
    assert len(session.code_lists) == 1


def test_delete_unused_list_succeeds(client, session):
    created = client.post("/ontology/code-lists/save", json={"code_list": {"label": "Colours"}})
    uri = created.json()["code_list"]["uri"]
    resp = client.post("/ontology/code-lists/delete", json={"uri": uri})
    assert resp.status_code == 200
    assert [e["uri"] for e in resp.json()["code_lists"]] == [STATUS]


def test_import_merges_skos(client, session):
    turtle = (
        '@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n'
        '<http://x.org/s> a skos:ConceptScheme ; skos:prefLabel "S" .\n'
        '<http://x.org/s/a> a skos:Concept ; skos:inScheme <http://x.org/s> ; skos:notation "A" .\n'
    )
    resp = client.post("/ontology/code-lists/import", json={"content": turtle, "format": "turtle"})
    assert resp.status_code == 200
    assert resp.json()["report"]["code_lists"] == 1
    assert {e["uri"] for e in session.code_lists} == {STATUS, "http://x.org/s"}


def test_import_of_garbage_is_a_bad_request(client, session):
    resp = client.post("/ontology/code-lists/import", json={"content": "<<<", "format": "turtle"})
    assert resp.status_code == 400


def test_export_returns_skos_text(client, session):
    body = client.get("/ontology/code-lists/export?format=turtle").json()
    assert body["success"] is True
    assert "ConceptScheme" in body["content"]


def test_export_unknown_format_is_a_bad_request(client, session):
    assert client.get("/ontology/code-lists/export?format=csv").status_code == 400
