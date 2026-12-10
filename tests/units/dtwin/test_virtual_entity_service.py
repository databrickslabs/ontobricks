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
    monkeypatch.setattr(service_module.DigitalTwin, "load_detached_domain", resolve)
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
        assert resolve.call_args.kwargs == {}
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


class TestLinkedView:
    """Prepare links the referenced entities in ``…_virtual``; reads prefer it."""

    async def test_reads_the_linked_view_without_loading_the_source(self, source, monkeypatch):
        _, resolve, _ = source
        local = MagicMock()
        local.get_triples_for_subjects.return_value = [
            {"subject": IRI, "predicate": "http://src.org/onto#city", "object": "Lyon"},
        ]
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        monkeypatch.setattr(
            GraphDBFactory, "get_build_graphdb", classmethod(lambda *_a, **_k: local)
        )
        monkeypatch.setattr(
            "back.core.graphdb.delta.Builder.Builder.virtual_view_fqn",
            lambda *_a, **_k: "cat.sch.triplestore_dom_V1_virtual",
        )
        authorized = []

        result = await VirtualEntityService.fetch_attributes(
            _domain([_reference()]),
            MagicMock(),
            MagicMock(),
            entity_uri=IRI,
            authorize=authorized.append,
        )

        assert result["attributes"] == {"city": "Lyon"}
        assert result["domain"] == "Sales"
        assert authorized == ["Sales"]  # the caller's role on the source still counts
        local.get_triples_for_subjects.assert_called_once_with(
            "cat.sch.triplestore_dom_V1_virtual", [IRI]
        )
        resolve.assert_not_called()

    async def test_falls_back_to_the_source_when_the_view_is_missing(self, source, monkeypatch):
        store, resolve, _ = source
        local = MagicMock()
        local.get_triples_for_subjects.side_effect = RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        monkeypatch.setattr(
            GraphDBFactory, "get_build_graphdb", classmethod(lambda *_a, **_k: local)
        )
        monkeypatch.setattr(
            "back.core.graphdb.delta.Builder.Builder.virtual_view_fqn",
            lambda *_a, **_k: "cat.sch.triplestore_dom_V1_virtual",
        )

        result = await VirtualEntityService.fetch_attributes(
            _domain([_reference()]), MagicMock(), MagicMock(), entity_uri=IRI
        )

        assert result["attributes"] == {"city": "Paris"}
        resolve.assert_called_once()
        store.get_triples_for_subjects.assert_called_once()


class TestResolveSources:
    """Each referenced context contributes its physical relations, not its graph."""

    @pytest.fixture
    def builders(self, monkeypatch):
        """``get_builder`` returns a builder named after the loaded context."""
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        def get_builder(target, *_a, **_k):
            builder = MagicMock()
            builder.data_table_fqn.return_value = f"cat.sch.{target}_V1_data"
            builder.overrides_fqn.return_value = f"cat.sch.{target}_V1_overrides"
            return builder

        monkeypatch.setattr(
            GraphDBFactory, "get_builder", staticmethod(get_builder)
        )

    def _loader(self, names):
        def load(name):
            if name not in names:
                raise NotFoundError(f"no context {name}")
            return name

        return load

    def test_groups_virtual_classes_by_source_context(self, builders):
        classes = [
            _reference(uri="http://a/Client"),
            _reference(name="Site", uri="http://a/Site"),
            _reference(
                name="Part",
                uri="http://b/Part",
                importedFrom={"domain": "Stock"},
            ),
            {"name": "Local", "uri": "http://t/Local"},
            _reference(name="Gone", uri="http://a/Gone", excluded=True),
        ]

        domain = _domain(classes)
        domain.ontology = {"base_uri": "http://tgt.org/onto#"}
        sources = VirtualEntityService.resolve_sources(
            domain,
            MagicMock(),
            load_source=self._loader({"Sales", "Stock"}),
        )

        assert sources == [
            {
                "source": "Sales",
                "data_fqn": "cat.sch.Sales_V1_data",
                "overrides_fqn": "cat.sch.Sales_V1_overrides",
                "class_uris": [
                    "http://src.org/onto#Client",
                    "http://a/Client",
                    "http://a/Site",
                ],
                # Client and Site share the snapshot of the fixture: one prefix.
                "instance_prefixes": ["http://src.org/onto/Client/"],
                "data_ns": "http://tgt.org/onto/",
            },
            {
                "source": "Stock",
                "data_fqn": "cat.sch.Stock_V1_data",
                "overrides_fqn": "cat.sch.Stock_V1_overrides",
                "class_uris": ["http://b/Part"],
                # No snapshot: the view falls back to the typed join.
                "instance_prefixes": [],
                "data_ns": "http://tgt.org/onto/",
            },
        ]

    def test_an_unreadable_source_is_skipped_not_fatal(self, builders):
        classes = [
            _reference(uri="http://a/Client"),
            _reference(name="Part", uri="http://b/Part", importedFrom={"domain": "Stock"}),
        ]

        sources = VirtualEntityService.resolve_sources(
            _domain(classes), MagicMock(), load_source=self._loader({"Stock"})
        )

        assert [s["source"] for s in sources] == ["Stock"]

    def test_an_unauthorized_source_is_skipped(self, builders):
        def refuse(_source):
            raise PermissionError("no role")

        sources = VirtualEntityService.resolve_sources(
            _domain([_reference(uri="http://a/Client")]),
            MagicMock(),
            load_source=lambda name: name,
            authorize=refuse,
        )
        assert sources == []

    def test_no_virtual_class_means_no_source(self, builders):
        assert (
            VirtualEntityService.resolve_sources(
                _domain([{"name": "Local", "uri": "u"}]),
                MagicMock(),
                load_source=lambda name: name,
            )
            == []
        )
