"""A virtual (reference) entity has no mapping here, but its relationships do."""

from unittest.mock import MagicMock

import pytest

from back.core.errors import ValidationError
from back.objects.mapping.Mapping import Mapping
from back.objects.mapping.MappingDiagnostics import MappingDiagnostics

pytestmark = pytest.mark.unit

ONTOLOGY = {
    "classes": [
        {"name": "Customer", "uri": "http://o#Customer"},
        {
            "name": "Order",
            "uri": "http://o#Order",
            "reference": True,
            "importedFrom": {"domain": "Sales", "uri": "http://src#Order"},
        },
        {"name": "Ghost", "uri": "http://o#Ghost"},
    ],
    "properties": [
        {"name": "places", "uri": "http://o#places", "domain": "Customer", "range": "Order"},
        {"name": "haunts", "uri": "http://o#haunts", "domain": "Customer", "range": "Ghost"},
    ],
}

LOOKUP = {
    "Customer": {"ontology_class": "http://o#Customer", "ontology_class_label": "Customer"},
}


def _rel(prop, target_uri, target_label):
    return {
        "property": f"http://o#{prop}",
        "property_label": prop,
        "source_class": "http://o#Customer",
        "source_class_label": "Customer",
        "target_class": target_uri,
        "target_class_label": target_label,
        "source_id_column": "customer_id",
        "target_id_column": "order_id",
        "sql_query": "",
    }


def _check(checks, name):
    return next(c for c in checks if c["check"] == name)


class TestVirtualEndpointDiagnostics:
    def test_virtual_target_is_ok_and_names_its_context(self):
        checks = MappingDiagnostics._diagnose_relationship(
            _rel("places", "http://o#Order", "Order"), LOOKUP, MappingDiagnostics._build_ontology_index(ONTOLOGY)
        )["checks"]
        target = _check(checks, "target_entity")
        assert target["status"] == "ok"
        assert "Virtual entity 'Order'" in target["detail"]
        assert "Sales" in target["detail"]

    def test_unmapped_local_target_is_still_an_error(self):
        checks = MappingDiagnostics._diagnose_relationship(
            _rel("haunts", "http://o#Ghost", "Ghost"), LOOKUP, MappingDiagnostics._build_ontology_index(ONTOLOGY)
        )["checks"]
        assert _check(checks, "target_entity")["status"] == "error"

    def test_virtual_endpoint_without_class_uri_is_still_resolved(self):
        rel = _rel("places", "", "Order")
        checks = MappingDiagnostics._diagnose_relationship(
            rel, LOOKUP, MappingDiagnostics._build_ontology_index(ONTOLOGY)
        )["checks"]
        assert _check(checks, "target_entity")["status"] == "ok"


def _domain():
    domain = MagicMock()
    domain.get_classes.return_value = ONTOLOGY["classes"]
    domain.get_entity_mappings.return_value = []
    domain.assignment = {"entities": []}
    domain.diff_meta.return_value = {}
    return domain


class TestEntityMappingIsRefused:
    def test_entity_mapping_for_virtual_class_is_refused_and_not_saved(self):
        domain = _domain()
        with pytest.raises(ValidationError, match="Sales"):
            Mapping(domain).add_or_update_entity_mapping(
                {"ontology_class": "http://o#Order", "id_column": "order_id"}
            )
        assert domain.assignment["entities"] == []
        domain.save.assert_not_called()

    def test_entity_mapping_for_local_class_is_saved(self):
        domain = _domain()
        Mapping(domain).add_or_update_entity_mapping(
            {"ontology_class": "http://o#Customer", "id_column": "customer_id"}
        )
        assert [m["ontology_class"] for m in domain.assignment["entities"]] == ["http://o#Customer"]
        domain.save.assert_called_once()
