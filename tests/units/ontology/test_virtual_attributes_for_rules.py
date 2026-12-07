"""Business rules read a virtual entity's source attributes, live and never stored."""

import copy

import pytest

from back.objects.ontology.EntityImport import EntityImport

pytestmark = pytest.mark.unit

SOURCE_CUSTOMER = "http://src.org/onto#Customer"


def _reference(**extra):
    return {
        "name": "Customer",
        "uri": "http://tgt.org/onto#Customer",
        "reference": True,
        "importedFrom": {"domain": "Sales", "version": "3", "uri": SOURCE_CUSTOMER},
        "dataProperties": [],
        **extra,
    }


def _source():
    return {
        "classes": [
            {
                "name": "Customer",
                "uri": SOURCE_CUSTOMER,
                "dataProperties": [
                    {"name": "loyaltyPoints", "uri": "http://src.org/onto#loyaltyPoints"},
                    {"name": "tier", "uri": "http://src.org/onto#tier"},
                ],
            }
        ]
    }


class TestReferencePins:
    def test_lists_the_pinned_versions_of_non_excluded_virtual_classes(self):
        ontology = {
            "classes": [
                _reference(),
                _reference(name="Gone", excluded=True, importedFrom={"domain": "Other"}),
                {"name": "Order"},
            ]
        }
        assert EntityImport.reference_pins(ontology) == {("Sales", "3")}

    def test_no_virtual_class_means_no_pin(self):
        assert EntityImport.reference_pins({"classes": [{"name": "Order"}]}) == set()


class TestWithVirtualAttributes:
    def test_virtual_class_gets_its_source_attributes_flagged(self):
        out = EntityImport.with_virtual_attributes(
            {"classes": [_reference()]}, {("Sales", "3"): _source()}
        )
        props = out["classes"][0]["dataProperties"]
        assert [p["name"] for p in props] == ["loyaltyPoints", "tier"]
        assert all(p["virtual"] is True and p["fromContext"] == "Sales" for p in props)
        # The source IRI is kept: build_uri_map later maps it to the local namespace.
        assert props[0]["uri"] == "http://src.org/onto#loyaltyPoints"

    def test_stored_attribute_is_not_duplicated(self):
        stored = _reference(dataProperties=[{"name": "tier", "uri": "http://tgt.org/onto#tier"}])
        out = EntityImport.with_virtual_attributes({"classes": [stored]}, {("Sales", "3"): _source()})
        names = [p["name"] for p in out["classes"][0]["dataProperties"]]
        assert names == ["tier", "loyaltyPoints"]
        assert out["classes"][0]["dataProperties"][0]["uri"] == "http://tgt.org/onto#tier"

    def test_unreadable_source_contributes_nothing(self):
        out = EntityImport.with_virtual_attributes({"classes": [_reference()]}, {})
        assert out["classes"][0]["dataProperties"] == []

    def test_input_ontology_is_not_mutated(self):
        ontology = {"classes": [_reference()]}
        snapshot = copy.deepcopy(ontology)
        EntityImport.with_virtual_attributes(ontology, {("Sales", "3"): _source()})
        assert ontology == snapshot

    def test_local_class_is_left_alone(self):
        local = {"name": "Order", "dataProperties": [{"name": "amount"}]}
        out = EntityImport.with_virtual_attributes({"classes": [local]}, {("Sales", "3"): _source()})
        assert out["classes"][0] == local
