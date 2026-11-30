"""Attributes of a virtual (reference) entity, read from its source context."""

from importlib import import_module
from unittest.mock import MagicMock

import pytest

from back.core.errors import InfrastructureError, NotFoundError
from back.objects.digitaltwin.node.VirtualEntityService import VirtualEntityService
from back.objects.ontology.ReferenceClass import ReferenceClass

pytestmark = pytest.mark.unit

service_module = import_module("back.objects.digitaltwin.node.VirtualEntityService")

RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
IRI = "http://src.org/onto/Client/42"


def _reference(**overrides):
    cls = {
        "name": "Client",
        "uri": "http://tgt.org/onto#Client",
        "reference": True,
        "importedFrom": {
            "domain": "Sales",
            "version": "3",
            "uri": "http://src.org/onto#Client",
            "instance_base": "http://src.org/onto/",
            "segment": "Client",
        },
    }
    cls.update(overrides)
    return cls


class TestForInstanceIri:
    def test_matches_the_class_minting_the_iri(self):
        local = {"name": "Order", "uri": "http://tgt.org/onto#Order"}
        assert ReferenceClass.for_instance_iri([local, _reference()], IRI)["name"] == "Client"

    def test_other_namespace_does_not_match(self):
        assert ReferenceClass.for_instance_iri([_reference()], "http://elsewhere/Client/42") is None

    def test_local_excluded_and_incomplete_classes_never_match(self):
        local = {"name": "Client", "uri": "x"}
        no_domain = _reference(importedFrom={"instance_base": "http://src.org/onto/", "segment": "Client"})
        assert ReferenceClass.for_instance_iri([local, no_domain, _reference(excluded=True)], IRI) is None


class TestLiteralAttributes:
    def test_keeps_literals_named_after_the_predicate(self):
        rows = [
            {"subject": IRI, "predicate": RDF_TYPE, "object": "http://src.org/onto#Client"},
            {"subject": IRI, "predicate": "http://src.org/onto#city", "object": "Paris"},
            {"subject": IRI, "predicate": "http://www.w3.org/2000/01/rdf-schema#label", "object": "Acme"},
            {"subject": IRI, "predicate": "http://src.org/onto#ownedBy", "object": "http://src.org/onto/Owner/1"},
            {"subject": IRI, "predicate": "http://src.org/onto#empty", "object": ""},
        ]
        assert VirtualEntityService.literal_attributes(rows) == {"city": "Paris", "label": "Acme"}

    def test_no_triples_no_attributes(self):
        assert VirtualEntityService.literal_attributes([]) == {}
        assert VirtualEntityService.literal_attributes(None) == {}


@pytest.fixture
def source(monkeypatch):
    """A readable source context whose graph holds one literal for the entity."""
    store = MagicMock()
    store.get_triples_for_subjects.return_value = [
        {"subject": IRI, "predicate": RDF_TYPE, "object": "http://src.org/onto#Client"},
        {"subject": IRI, "predicate": "http://src.org/onto#city", "object": "Paris"},
    ]
    target = object()
    resolve = MagicMock(return_value=target)
    monkeypatch.setattr(service_module.DigitalTwin, "resolve_domain", resolve)
    monkeypatch.setattr(service_module, "get_graphdb", lambda *_a, **_k: store)
    monkeypatch.setattr(service_module, "effective_graph_query_table", lambda *_a, **_k: "cat.sch.graph")
    return store, resolve, target


def _domain(classes):
    domain = MagicMock()
    domain.get_classes.return_value = classes
    return domain


class TestFetchAttributes:
    async def test_reads_the_source_graph_read_only(self, source):
        store, resolve, _ = source
        authorized = []

        result = await VirtualEntityService.fetch_attributes(
            _domain([_reference()]),
            MagicMock(),
            MagicMock(),
            entity_uri=IRI,
            authorize=authorized.append,
        )

        assert result["attributes"] == {"city": "Paris"}
        assert result["domain"] == "Sales"
        assert result["class_name"] == "Client"
        assert result["message"] == ""
        assert authorized == ["Sales"]
        assert resolve.call_args.args[0] == "Sales"
        assert resolve.call_args.kwargs == {"read_only": True}
        store.get_triples_for_subjects.assert_called_once_with("cat.sch.graph", [IRI])

    async def test_unknown_entity_in_the_source_graph_is_reported(self, source):
        store, _, _ = source
        store.get_triples_for_subjects.return_value = []

        result = await VirtualEntityService.fetch_attributes(
            _domain([_reference()]), MagicMock(), MagicMock(), entity_uri=IRI
        )

        assert result["attributes"] == {}
        assert "Sales" in result["message"]

    async def test_refused_authorization_stops_before_any_read(self, source):
        _, resolve, _ = source

        def deny(_name):
            raise PermissionError("no")

        with pytest.raises(PermissionError):
            await VirtualEntityService.fetch_attributes(
                _domain([_reference()]), MagicMock(), MagicMock(), entity_uri=IRI, authorize=deny
            )
        resolve.assert_not_called()

    async def test_local_entity_is_not_found(self, source):
        with pytest.raises(NotFoundError):
            await VirtualEntityService.fetch_attributes(
                _domain([{"name": "Client", "uri": "x"}]), MagicMock(), MagicMock(), entity_uri=IRI
            )

    async def test_source_without_a_graph_is_an_infrastructure_error(self, source, monkeypatch):
        monkeypatch.setattr(service_module, "effective_graph_query_table", lambda *_a, **_k: "")
        with pytest.raises(InfrastructureError):
            await VirtualEntityService.fetch_attributes(
                _domain([_reference()]), MagicMock(), MagicMock(), entity_uri=IRI
            )
