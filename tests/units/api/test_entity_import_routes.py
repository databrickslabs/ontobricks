"""Route wiring for Studio Import entity (handlers called directly)."""

import asyncio
from types import SimpleNamespace

import pytest

from back.core.errors import ValidationError

pytestmark = pytest.mark.unit

SOURCE = {
    "base_uri": "http://src.org/onto#",
    "classes": [
        {"name": "Customer", "uri": "http://src.org/onto#Customer", "parent": ""},
        {"name": "Order", "uri": "http://src.org/onto#Order", "parent": ""},
    ],
    "properties": [
        {"name": "places", "uri": "http://src.org/onto#places",
         "domain": "Customer", "range": "Order"},
    ],
}


class _Request:
    def __init__(self, payload):
        self._payload = payload

    async def json(self):
        return self._payload


@pytest.fixture
def ctx(monkeypatch, domain_session):
    from api.routers.internal import ontology as routes

    domain_session.ontology["base_uri"] = "http://tgt.org/onto#"
    monkeypatch.setattr(routes, "get_domain", lambda _mgr: domain_session)
    calls = []

    async def fake_load(_domain, _settings, name):
        calls.append(name)
        return SOURCE, "4"

    monkeypatch.setattr(routes, "_load_source_ontology", fake_load)
    return SimpleNamespace(routes=routes, calls=calls, domain=domain_session)


def test_catalog_returns_entities_and_relationships(ctx):
    body = asyncio.run(ctx.routes.entity_import_catalog("Sales", session_mgr=None, settings=None))
    assert body["success"] is True
    assert body["version"] == "4"
    assert [e["name"] for e in body["entities"]] == ["Customer", "Order"]
    assert body["relationships"][0]["name"] == "places"


def test_import_reloads_source_server_side(ctx):
    req = _Request({"domain": "Sales", "entities": ["Customer", "Order"], "renames": {}})
    body = asyncio.run(ctx.routes.entity_import(req, session_mgr=None, settings=None))
    assert ctx.calls == ["Sales"]
    assert set(body["imported"]) == {"Customer", "Order"}
    assert body["relationships"] == ["places"]
    assert {c["name"] for c in ctx.domain.ontology["classes"]} >= {"Customer", "Order"}


@pytest.mark.parametrize("payload", [
    {"domain": "", "entities": ["Customer"]},
    {"domain": "Sales", "entities": []},
])
def test_import_requires_domain_and_entities(ctx, payload):
    with pytest.raises(ValidationError):
        asyncio.run(ctx.routes.entity_import(_Request(payload), session_mgr=None, settings=None))


def test_load_source_rejects_current_domain():
    from api.routers.internal import ontology as routes

    current = SimpleNamespace(info={"name": "Sales"}, domain_folder="sales")
    with pytest.raises(ValidationError):
        asyncio.run(routes._load_source_ontology(current, None, "SALES"))


def test_import_creates_virtual_entity_absent_from_context(ctx):
    req = _Request({"domain": "Sales", "entities": [], "links": ["Customer"], "renames": {}})
    body = asyncio.run(ctx.routes.entity_import(req, session_mgr=None, settings=None))
    assert body["linked"] == ["Customer"]


def test_import_forwards_links_and_allows_links_only(ctx):
    target_customer = {"name": "Customer", "uri": "http://tgt.org/onto#Customer", "parent": ""}
    ctx.domain.ontology["classes"].append(target_customer)
    body = asyncio.run(ctx.routes.entity_import(
        _Request({"domain": "Sales", "entities": [], "links": ["Customer"]}),
        session_mgr=None, settings=None,
    ))
    assert body["linked"] == ["Customer"]
    customer = next(c for c in ctx.domain.ontology["classes"] if c["name"] == "Customer")
    assert customer["reference"] is True
    assert customer["importedFrom"]["domain"] == "Sales"


def test_unlink_route_turns_linked_class_local(ctx):
    ctx.domain.ontology["classes"].append({
        "name": "Customer", "uri": "http://tgt.org/onto#Customer", "parent": "",
        "reference": True, "importedFrom": {"domain": "Sales", "uri": "x"},
    })
    body = asyncio.run(ctx.routes.entity_import_unlink(_Request({"entity": "Customer"}), session_mgr=None))
    assert body == {"success": True, "name": "Customer"}
    customer = next(c for c in ctx.domain.ontology["classes"] if c["name"] == "Customer")
    assert "reference" not in customer


def test_unlink_requires_entity_name(ctx):
    with pytest.raises(ValidationError):
        asyncio.run(ctx.routes.entity_import_unlink(_Request({"entity": " "}), session_mgr=None))


class TestLoadedOntologyVirtualInheritance:
    """``/ontology/get-loaded-ontology`` carries the source attributes of virtual parents."""

    @staticmethod
    def _wire(monkeypatch, domain_session, loader):
        from api.routers.internal import ontology as routes
        from back.objects import registry

        domain_session.ontology["classes"] = [
            {"name": "Person", "uri": "http://tgt.org/onto#Person", "reference": True,
             "importedFrom": {"domain": "Sales", "uri": "http://src.org/onto#Person"},
             "dataProperties": []},
            {"name": "Employee", "uri": "http://tgt.org/onto#Employee", "parent": "Person",
             "dataProperties": []},
        ]
        monkeypatch.setattr(routes, "get_domain", lambda _mgr: domain_session)

        class _Svc:
            @staticmethod
            def from_context(_domain, _settings):
                return _Svc()

            load_latest_domain_data = staticmethod(loader)
            _extract_latest_ontology = staticmethod(lambda doc: doc)

        monkeypatch.setattr(registry, "RegistryService", _Svc)
        return routes

    def test_child_attributes_come_from_the_source(self, monkeypatch, domain_session):
        source = {"classes": [{"name": "Person", "uri": "http://src.org/onto#Person",
                               "dataProperties": [{"name": "fullName"}]}]}
        routes = self._wire(monkeypatch, domain_session, lambda name: (True, source, "1", ""))
        body = asyncio.run(routes.get_loaded_ontology(session_mgr=None, settings=None))
        employee = next(c for c in body["ontology"]["classes"] if c["name"] == "Employee")
        assert [a["name"] for a in employee["dataProperties"]] == ["fullName"]
        stored = next(c for c in domain_session.ontology["classes"] if c["name"] == "Employee")
        assert stored["dataProperties"] == []

    def test_unreadable_source_still_loads(self, monkeypatch, domain_session):
        routes = self._wire(monkeypatch, domain_session, lambda name: (False, {}, "", "boom"))
        body = asyncio.run(routes.get_loaded_ontology(session_mgr=None, settings=None))
        employee = next(c for c in body["ontology"]["classes"] if c["name"] == "Employee")
        assert employee["dataProperties"] == []
