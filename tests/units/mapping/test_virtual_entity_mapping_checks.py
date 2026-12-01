"""Mapping-side checks for virtual (reference) entities.

Entity mappings are refused for a virtual class, but its relationships stay
mappable, gap reporting must ignore it, and the generated R2RML must mint the
source context's IRIs on every relationship end that points at it.
"""

from unittest.mock import MagicMock

import pytest
from rdflib import Graph, Namespace
from rdflib.namespace import RDF

from back.core.w3c.r2rml.R2RMLGenerator import R2RMLGenerator
from back.objects.mapping.Mapping import Mapping

pytestmark = pytest.mark.unit

RR = Namespace("http://www.w3.org/ns/r2rml#")
BASE = "http://test.org/ontology#"
LOCAL_NS = "http://test.org/ontology/"
SRC_NS = "http://src.org/onto/"


def _virtual(name, *, instance_base=SRC_NS, segment=None, domain="Sales", **extra):
    return {
        "name": name,
        "uri": f"{BASE}{name}",
        "reference": True,
        "importedFrom": {
            "domain": domain,
            "version": "1",
            "uri": f"http://src.org/onto#{name}",
            "instance_base": instance_base,
            "segment": segment or name,
        },
        **extra,
    }


def _local(name, **extra):
    return {"name": name, "uri": f"{BASE}{name}", **extra}


def _entity(name, id_column):
    return {
        "ontology_class": f"{BASE}{name}",
        "ontology_class_label": name,
        "sql_query": f"SELECT * FROM {name.lower()}",
        "id_column": id_column,
        "attribute_mappings": {},
    }


def _relationship(prop, source, target, source_column, target_column, **extra):
    return {
        "property": f"{BASE}{prop}",
        "property_label": prop,
        "source_class": f"{BASE}{source}",
        "target_class": f"{BASE}{target}",
        "source_class_label": source,
        "target_class_label": target,
        "source_column": source_column,
        "target_column": target_column,
        "sql_query": f"SELECT {source_column}, {target_column} FROM t",
        "direction": "forward",
        **extra,
    }


def _property(name, domain, range_):
    return {"name": name, "uri": f"{BASE}{name}", "domain": domain, "range": range_}


def _generate(classes, properties, entities, relationships, **ontology_extra):
    ontology = {"base_uri": BASE, "classes": classes, "properties": properties, **ontology_extra}
    mapping = {"entities": entities, "relationships": relationships}
    return R2RMLGenerator.generate_r2rml_from_config(mapping, ontology)


def _relationship_templates(r2rml):
    """``{property name: (subject template, object template)}`` of the relationship maps."""
    graph = Graph().parse(data=r2rml, format="turtle")
    result = {}
    for triples_map in graph.subjects(RDF.type, RR.TriplesMap):
        name = str(triples_map)
        if "TriplesMap_Rel_" not in name:
            continue
        subject = graph.value(graph.value(triples_map, RR.subjectMap), RR.template)
        object_map = graph.value(graph.value(triples_map, RR.predicateObjectMap), RR.objectMap)
        prop = name.rsplit("TriplesMap_Rel_", 1)[1].rsplit("_", 1)[0]
        result[prop] = (str(subject), str(graph.value(object_map, RR.template)))
    return result


class TestRelationshipEndsInR2rml:
    def test_virtual_source_end_uses_the_source_namespace(self):
        r2rml = _generate(
            [_virtual("Client"), _local("Order")],
            [_property("hasOrders", "Client", "Order")],
            [_entity("Order", "order_id")],
            [_relationship("hasOrders", "Client", "Order", "client_id", "order_id")],
        )
        assert _relationship_templates(r2rml)["hasOrders"] == (
            f"{SRC_NS}Client/{{client_id}}",
            f"{LOCAL_NS}Order/{{order_id}}",
        )

    def test_reverse_direction_swaps_the_ends_before_minting(self):
        r2rml = _generate(
            [_virtual("Client"), _local("Order")],
            [_property("placedBy", "Order", "Client")],
            [_entity("Order", "order_id")],
            [_relationship("placedBy", "Order", "Client", "order_id", "client_id",
                           direction="reverse")],
        )
        assert _relationship_templates(r2rml)["placedBy"] == (
            f"{SRC_NS}Client/{{client_id}}",
            f"{LOCAL_NS}Order/{{order_id}}",
        )

    def test_relationship_between_two_virtual_entities_uses_each_source_namespace(self):
        other = "http://ops.org/onto/"
        r2rml = _generate(
            [_virtual("Client"), _virtual("Site", instance_base=other, domain="Ops")],
            [_property("visits", "Client", "Site")],
            [],
            [_relationship("visits", "Client", "Site", "client_id", "site_id")],
        )
        assert _relationship_templates(r2rml)["visits"] == (
            f"{SRC_NS}Client/{{client_id}}",
            f"{other}Site/{{site_id}}",
        )

    def test_hierarchy_scope_keeps_the_frozen_root_segment_of_the_source(self):
        classes = [
            _local("Person"),
            _local("Customer", parent="Person"),
            _virtual("Client", segment="Account"),
        ]
        r2rml = _generate(
            classes,
            [_property("represents", "Customer", "Client")],
            [_entity("Customer", "customer_id")],
            [_relationship("represents", "Customer", "Client", "customer_id", "client_id")],
            identity_scope="hierarchy",
        )
        assert _relationship_templates(r2rml)["represents"] == (
            f"{LOCAL_NS}Person/{{customer_id}}",
            f"{SRC_NS}Account/{{client_id}}",
        )

    def test_ends_are_resolved_from_the_property_when_the_mapping_has_no_class(self):
        relationship = _relationship("placedBy", "Order", "Client", "order_id", "client_id")
        for key in ("source_class", "target_class", "source_class_label", "target_class_label"):
            relationship[key] = ""
        r2rml = _generate(
            [_virtual("Client"), _local("Order")],
            [_property("placedBy", "Order", "Client")],
            [_entity("Order", "order_id")],
            [relationship],
        )
        assert _relationship_templates(r2rml)["placedBy"][1] == f"{SRC_NS}Client/{{client_id}}"

    def test_excluded_virtual_entity_drops_the_relationships_that_touch_it(self):
        excluded = {**_entity("Client", "client_id"), "excluded": True}
        r2rml = _generate(
            [_virtual("Client"), _local("Order")],
            [_property("placedBy", "Order", "Client")],
            [_entity("Order", "order_id"), excluded],
            [_relationship("placedBy", "Order", "Client", "order_id", "client_id")],
        )
        assert _relationship_templates(r2rml) == {}
        assert "TriplesMap_Order" in r2rml

    def test_generation_is_stable(self):
        args = (
            [_virtual("Client"), _local("Order")],
            [_property("placedBy", "Order", "Client")],
            [_entity("Order", "order_id"), _entity("Client", "client_id")],
            [_relationship("placedBy", "Order", "Client", "order_id", "client_id")],
        )
        assert _generate(*args) == _generate(*args)

    def test_only_local_entities_get_an_entity_triples_map(self):
        r2rml = _generate(
            [_virtual("Client"), _local("Order"), _local("Invoice")],
            [],
            [_entity("Order", "order_id"), _entity("Client", "client_id"),
             _entity("Invoice", "invoice_id")],
            [],
        )
        graph = Graph().parse(data=r2rml, format="turtle")
        classes = {str(o) for o in graph.objects(None, RR["class"])}
        assert classes == {f"{BASE}Order", f"{BASE}Invoice"}


class TestMappingGaps:
    CLIENT = _virtual("Client", dataProperties=[{"name": "city"}])
    ORDER = _local("Order")

    def test_virtual_entity_is_never_reported_as_unmapped(self):
        unmapped, *_ = Mapping.compute_mapping_gaps([self.CLIENT, self.ORDER], [], [], [])
        assert [e["name"] for e in unmapped] == ["Order"]

    def test_virtual_entity_without_a_mapping_has_no_unmapped_attributes(self):
        _, _, attributes, *_ = Mapping.compute_mapping_gaps([self.CLIENT], [], [], [])
        assert attributes == []

    def test_relationship_to_a_virtual_entity_is_unmapped_until_it_is_mapped(self):
        props = [{"name": "placedBy", "uri": f"{BASE}placedBy", "domain": "Order", "range": "Client"}]
        _, unmapped, *_ = Mapping.compute_mapping_gaps([self.CLIENT, self.ORDER], props, [], [])
        assert [r["name"] for r in unmapped] == ["placedBy"]
        mapped = [{"property": f"{BASE}placedBy"}]
        _, unmapped, *_ = Mapping.compute_mapping_gaps([self.CLIENT, self.ORDER], props, [], mapped)
        assert unmapped == []

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Known gap: a leftover (inactive) local mapping on a linked class still counts "
            "as an entity mapping, so the attributes of the virtual entity are reported "
            "as unmapped in the completeness view."
        ),
    )
    def test_leftover_local_mapping_does_not_report_attributes_of_a_virtual_entity(self):
        leftover = [{"ontology_class": f"{BASE}Client", "attribute_mappings": {}}]
        _, _, attributes, *_ = Mapping.compute_mapping_gaps([self.CLIENT], [], leftover, [])
        assert attributes == []


def _domain(classes, *, entities=(), relationships=()):
    domain = MagicMock()
    domain.get_classes.return_value = classes
    domain.get_entity_mappings.return_value = list(entities)
    domain.get_relationship_mappings.return_value = list(relationships)
    domain.assignment = {"entities": list(entities), "relationships": list(relationships)}
    domain.diff_meta.return_value = {}
    return domain


class TestMappingOperations:
    def test_relationship_to_a_virtual_entity_can_be_mapped(self):
        domain = _domain([_virtual("Client"), _local("Order")])
        was_update, saved = Mapping(domain).add_or_update_relationship_mapping(
            {"property": f"{BASE}placedBy", "property_label": "placedBy",
             "source_class": f"{BASE}Order", "target_class": f"{BASE}Client",
             "source_id_column": "order_id", "target_id_column": "client_id",
             "sql_query": "SELECT order_id, client_id FROM orders"}
        )
        assert was_update is False
        assert domain.assignment["relationships"] == [saved]
        assert saved["target_class"] == f"{BASE}Client"
        domain.save.assert_called_once()

    def test_unlinked_class_accepts_an_entity_mapping_again(self):
        unlinked = {**_virtual("Client")}
        unlinked.pop("reference")
        domain = _domain([unlinked])
        Mapping(domain).add_or_update_entity_mapping(
            {"ontology_class": f"{BASE}Client", "id_column": "client_id"}
        )
        assert [m["ontology_class"] for m in domain.assignment["entities"]] == [f"{BASE}Client"]

    def test_leftover_mapping_of_a_virtual_entity_can_still_be_deleted(self):
        leftover = {"ontology_class": f"{BASE}Client", "id_column": "client_id"}
        domain = _domain([_virtual("Client")], entities=[leftover])
        assert Mapping(domain).delete_entity_mapping(f"{BASE}Client") is True
        assert domain.assignment["entities"] == []
        domain.save.assert_called_once()


class TestRelationshipDiagnostics:
    ONTOLOGY = {
        "classes": [_virtual("Client"), _local("Order"), _local("Ghost")],
        "properties": [
            _property("hasOrders", "Client", "Order"),
            _property("haunts", "Client", "Ghost"),
        ],
    }
    LOOKUP = {"Order": {"ontology_class": f"{BASE}Order", "ontology_class_label": "Order"}}

    def _checks(self, relationship):
        index = Mapping._build_ontology_index(self.ONTOLOGY)
        result = Mapping._diagnose_relationship(relationship, self.LOOKUP, index)
        return {c["check"]: c for c in result["checks"]}

    def test_virtual_source_end_is_resolved(self):
        checks = self._checks(_relationship("hasOrders", "Client", "Order", "client_id", "order_id"))
        assert checks["source_entity"]["status"] == "ok"
        assert "Virtual entity 'Client'" in checks["source_entity"]["detail"]
        assert checks["target_entity"]["status"] == "ok"

    def test_virtual_end_does_not_hide_an_unmapped_local_end(self):
        checks = self._checks(_relationship("haunts", "Client", "Ghost", "client_id", "ghost_id"))
        assert checks["source_entity"]["status"] == "ok"
        assert checks["target_entity"]["status"] == "error"

    def test_both_ends_virtual_are_ok(self):
        index = Mapping._build_ontology_index(
            {"classes": [_virtual("Client"), _virtual("Site", domain="Ops")],
             "properties": [_property("visits", "Client", "Site")]}
        )
        result = Mapping._diagnose_relationship(
            _relationship("visits", "Client", "Site", "client_id", "site_id"), {}, index
        )
        checks = {c["check"]: c for c in result["checks"]}
        assert checks["source_entity"]["status"] == checks["target_entity"]["status"] == "ok"
        assert "Ops" in checks["target_entity"]["detail"]
