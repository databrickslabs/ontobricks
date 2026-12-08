"""Graph-side checks for virtual (reference) entities.

A virtual entity has no triples in this context's graph: it only exists as a
relationship endpoint, minted in its source context's namespace. These tests
pin that every graph-facing lookup (class matching, derived bridge, attribute
read, ecosystem links) agrees on the same entity IRI.
"""

from importlib import import_module
from unittest.mock import MagicMock

import pytest
from rdflib import Graph, Namespace

from back.core.errors import InfrastructureError, NotFoundError
from back.core.w3c.r2rml.R2RMLGenerator import R2RMLGenerator
from back.objects.digitaltwin.node.NodeContextService import NodeContextService
from back.objects.digitaltwin.node.VirtualEntityService import VirtualEntityService
from back.objects.ontology.EntityImport import EntityImport
from back.objects.ontology.ReferenceClass import ReferenceClass
from back.objects.registry.ontology_links import extract_domain_links

pytestmark = pytest.mark.unit

service_module = import_module("back.objects.digitaltwin.node.VirtualEntityService")

RR = Namespace("http://www.w3.org/ns/r2rml#")
RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
SRC = "http://src.org/onto#"
TGT = "http://tgt.org/onto#"


def _reference(name="Client", *, segment=None, base="http://src.org/onto/", domain="Sales", **extra):
    return {
        "name": name,
        "uri": f"{TGT}{name}",
        "reference": True,
        "importedFrom": {
            "domain": domain,
            "version": "3",
            "uri": f"{SRC}{name}",
            "instance_base": base,
            "segment": segment or name,
        },
        **extra,
    }


class TestMatchOntologyClass:
    def test_virtual_entity_iri_matches_its_class_by_path_segment(self):
        classes = [{"name": "Order", "uri": f"{TGT}Order"}, _reference()]
        matched = NodeContextService.match_ontology_class("http://src.org/onto/Client/42", classes)
        assert matched["name"] == "Client"

    def test_exact_class_uri_prefix_wins_over_a_path_segment_match(self):
        exact = {"name": "Thing", "uri": "http://src.org/onto/Client"}
        classes = [_reference(), exact]
        matched = NodeContextService.match_ontology_class("http://src.org/onto/Client/42", classes)
        assert matched is exact

    def test_unrelated_iri_matches_nothing(self):
        assert NodeContextService.match_ontology_class("http://elsewhere/Thing/1", [_reference()]) is None

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Known gap: under the hierarchy IRI scope the source mints the root segment "
            "(Person) for a subclass (Customer); the class lookup only knows the class "
            "name, so the node of a virtual subclass resolves to no class and gets no bridge."
        ),
    )
    def test_virtual_subclass_iri_under_hierarchy_scope_matches_its_class(self):
        customer = _reference("Customer", segment="Person")
        matched = NodeContextService.match_ontology_class("http://src.org/onto/Person/42", [customer])
        assert matched is customer


def _source(scope):
    ontology = {
        "base_uri": SRC,
        "classes": [
            {"name": "Person", "uri": f"{SRC}Person", "label": "Person", "parent": "",
             "dataProperties": []},
            {"name": "Customer", "uri": f"{SRC}Customer", "label": "Customer",
             "parent": "Person", "dataProperties": []},
        ],
        "properties": [],
    }
    if scope:
        ontology["identity_scope"] = scope
    return ontology


class TestOneIriAcrossTheGraphLookups:
    """The R2RML template, the derived bridge and the attribute read share one IRI."""

    @pytest.mark.parametrize(
        "scope, segment", [(None, "Customer"), ("hierarchy", "Person")]
    )
    def test_relationship_template_bridge_and_lookup_agree(self, domain_session, scope, segment):
        session = domain_session
        session.ontology["base_uri"] = TGT
        session.ontology["classes"] = [{"name": "Order", "uri": f"{TGT}Order", "label": "Order"}]
        session.ontology["properties"] = []
        EntityImport(session).import_entities(
            _source(scope), [], {}, source_domain="Sales", source_version="3", links=["Customer"]
        )
        customer = next(c for c in session.get_classes() if c["name"] == "Customer")
        session.ontology["properties"].append(
            {"name": "placedBy", "uri": f"{TGT}placedBy", "domain": "Order", "range": "Customer"}
        )

        r2rml = R2RMLGenerator.generate_r2rml_from_config(
            {
                "entities": [{
                    "ontology_class": f"{TGT}Order", "ontology_class_label": "Order",
                    "sql_query": "SELECT * FROM orders", "id_column": "order_id",
                    "attribute_mappings": {},
                }],
                "relationships": [{
                    "property": f"{TGT}placedBy", "property_label": "placedBy",
                    "source_class": f"{TGT}Order", "source_class_label": "Order",
                    "target_class": customer["uri"], "target_class_label": "Customer",
                    "source_column": "order_id", "target_column": "customer_id",
                    "sql_query": "SELECT order_id, customer_id FROM orders",
                    "direction": "forward",
                }],
            },
            session.ontology,
        )
        graph = Graph().parse(data=r2rml, format="turtle")
        templates = {str(o) for o in graph.objects(None, RR.template)}
        expected = f"http://src.org/onto/{segment}/{{customer_id}}"
        assert expected in templates

        iri = expected.replace("{customer_id}", "42")
        found = ReferenceClass.for_instance_iri(session.get_classes(), iri)
        assert found is customer
        assert NodeContextService.reference_bridge(found, "42")["instance_iri"] == iri
        local_iris = [t for t in templates if t.startswith("http://tgt.org/onto/")]
        assert local_iris == ["http://tgt.org/onto/Order/{order_id}"]


class TestForInstanceIri:
    def test_prefix_must_end_at_the_segment_boundary(self):
        client = _reference()
        assert ReferenceClass.for_instance_iri([client], "http://src.org/onto/ClientX/42") is None
        assert ReferenceClass.for_instance_iri([client], "http://src.org/onto/Client") is None

    def test_hierarchy_root_segment_matches_the_virtual_subclass(self):
        customer = _reference("Customer", segment="Person")
        found = ReferenceClass.for_instance_iri([customer], "http://src.org/onto/Person/7")
        assert found is customer

    def test_two_sources_resolve_to_their_own_class(self):
        sales = _reference("Client", domain="Sales")
        ops = _reference("Site", base="http://ops.org/onto/", domain="Ops")
        assert ReferenceClass.for_instance_iri([sales, ops], "http://ops.org/onto/Site/1") is ops
        assert ReferenceClass.for_instance_iri([sales, ops], "http://src.org/onto/Client/1") is sales

    def test_snapshot_missing_segment_or_base_never_matches(self):
        no_segment = _reference()
        no_segment["importedFrom"]["segment"] = ""
        no_base = _reference()
        no_base["importedFrom"]["instance_base"] = ""
        assert ReferenceClass.for_instance_iri([no_segment, no_base], "http://src.org/onto/Client/1") is None


class TestLiteralAttributes:
    @pytest.mark.parametrize(
        "value, expected",
        [(0, "0"), (False, "False"), (3.5, "3.5"), ("urn:isbn:1", "urn:isbn:1")],
    )
    def test_non_http_values_are_literals(self, value, expected):
        row = {"predicate": f"{SRC}age", "object": value}
        assert VirtualEntityService.literal_attributes([row]) == {"age": expected}

    def test_http_and_https_objects_are_links_not_attributes(self):
        rows = [
            {"predicate": f"{SRC}a", "object": "http://x/1"},
            {"predicate": f"{SRC}b", "object": "https://x/2"},
        ]
        assert VirtualEntityService.literal_attributes(rows) == {}

    def test_last_value_of_a_repeated_predicate_wins(self):
        rows = [
            {"predicate": f"{SRC}city", "object": "Paris"},
            {"predicate": f"{SRC}city", "object": "Lyon"},
        ]
        assert VirtualEntityService.literal_attributes(rows) == {"city": "Lyon"}

    def test_rows_without_a_predicate_are_skipped(self):
        rows = [{"object": "x"}, {"predicate": "", "object": "y"}]
        assert VirtualEntityService.literal_attributes(rows) == {}

    def test_type_triple_is_never_an_attribute(self):
        rows = [{"predicate": RDF_TYPE, "object": "plain text"}]
        assert VirtualEntityService.literal_attributes(rows) == {}


IRI = "http://src.org/onto/Client/42"


@pytest.fixture
def source(monkeypatch):
    store = MagicMock()
    store.get_triples_for_subjects.return_value = [
        {"subject": IRI, "predicate": f"{SRC}city", "object": "Paris"},
    ]
    resolve = MagicMock(return_value=object())
    monkeypatch.setattr(service_module.DigitalTwin, "load_detached_domain", resolve)
    monkeypatch.setattr(service_module, "get_graphdb", lambda *_a, **_k: store)
    monkeypatch.setattr(service_module, "effective_graph_query_table", lambda *_a, **_k: "cat.sch.graph")
    return store, resolve


def _domain(classes):
    domain = MagicMock()
    domain.get_classes.return_value = classes
    return domain


async def _fetch(classes, iri=IRI, authorize=None):
    return await VirtualEntityService.fetch_attributes(
        _domain(classes), MagicMock(), MagicMock(), entity_uri=iri, authorize=authorize
    )


class TestFetchAttributesChecks:
    async def test_excluded_virtual_entity_is_not_found(self, source):
        _, resolve = source
        with pytest.raises(NotFoundError):
            await _fetch([_reference(excluded=True)])
        resolve.assert_not_called()

    async def test_unsafe_graph_table_name_is_refused(self, source, monkeypatch):
        store, _ = source
        monkeypatch.setattr(
            service_module, "effective_graph_query_table", lambda *_a, **_k: "cat.sch.graph; DROP"
        )
        with pytest.raises(InfrastructureError):
            await _fetch([_reference()])
        store.get_triples_for_subjects.assert_not_called()

    async def test_source_without_a_graph_backend_is_an_infrastructure_error(self, source, monkeypatch):
        monkeypatch.setattr(service_module, "get_graphdb", lambda *_a, **_k: None)
        with pytest.raises(InfrastructureError, match="Sales"):
            await _fetch([_reference()])

    async def test_unreadable_source_context_propagates(self, source):
        _, resolve = source
        resolve.side_effect = NotFoundError("Context 'Sales' not found")
        with pytest.raises(NotFoundError):
            await _fetch([_reference()])

    async def test_entity_of_the_second_source_is_authorized_and_read_there(self, source):
        _, resolve = source
        sales = _reference("Client", domain="Sales")
        ops = _reference("Site", base="http://ops.org/onto/", domain="Ops")
        authorized = []
        result = await _fetch([sales, ops], "http://ops.org/onto/Site/9", authorized.append)
        assert authorized == ["Ops"]
        assert resolve.call_args.args[0] == "Ops"
        assert (result["domain"], result["class_name"]) == ("Ops", "Site")

    async def test_virtual_subclass_under_hierarchy_scope_is_read_at_the_root_iri(self, source):
        store, _ = source
        customer = _reference("Customer", segment="Person")
        iri = "http://src.org/onto/Person/42"
        result = await _fetch([customer], iri)
        assert result["class_name"] == "Customer"
        store.get_triples_for_subjects.assert_called_once_with("cat.sch.graph", [iri])


class TestEcosystemLinks:
    def test_empty_ontology_has_no_links(self):
        assert extract_domain_links({}) == ([], [])

    def test_virtual_link_defaults_the_emoji_and_names_the_source_entity(self):
        client = _reference("Client")
        _, links = extract_domain_links({"classes": [client]})
        assert links == [{
            "class": "Client",
            "class_uri": f"{TGT}Client",
            "emoji": "📦",
            "source_domain": "Sales",
            "source_version": "3",
            "source_class_name": "Client",
            "source_class_uri": f"{SRC}Client",
        }]

    def test_links_follow_class_order_and_bridges_use_the_legacy_alias(self):
        first = _reference("Client")
        plain = {
            "name": "Order", "uri": f"{TGT}Order", "emoji": "🧾",
            "bridges": [{"target_project": "Ops", "target_class_name": "Job",
                         "target_class_uri": "j", "label": "same"}],
        }
        last = _reference("Site", domain="Ops")
        bridges, links = extract_domain_links({"classes": [first, plain, last]})
        assert [v["class"] for v in links] == ["Client", "Site"]
        assert [(b["source_class"], b["target_domain"]) for b in bridges] == [("Order", "Ops")]


class TestDerivedBridgeEdges:
    def test_manual_bridge_with_the_legacy_alias_and_same_name_suppresses_the_derived_one(self):
        client = _reference("Client", bridges=[
            {"target_project": "Sales", "target_class_name": "Client", "label": "manual"}
        ])
        assert NodeContextService.reference_bridge(client, "42") is None

    def test_snapshot_without_a_segment_gives_a_bridge_without_an_exact_iri(self):
        client = _reference("Client")
        client["importedFrom"]["segment"] = ""
        bridge = NodeContextService.reference_bridge(client, "42")
        assert bridge["auto"] is True
        assert bridge["instance_iri"] == ""

    def test_listing_normalizes_manual_bridges_and_ends_with_the_derived_one(self):
        client = _reference("Client", bridges=[
            {"target_project": "Ops", "target_class_name": "Site", "label": ""}
        ])
        entries = NodeContextService.class_bridge_entries(client)
        assert [e["target_domain"] for e in entries] == ["Ops", "Sales"]
        assert entries[-1]["auto"] is True
        assert "auto" not in entries[0]
