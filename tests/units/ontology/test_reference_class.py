"""ReferenceClass helpers: a virtual class has no entity mapping here and resolves to its source."""

import pytest

from back.core.errors import ValidationError
from back.objects.ontology.ReferenceClass import ReferenceClass

pytestmark = pytest.mark.unit

VIRTUAL = {
    "name": "Client",
    "uri": "http://o#Client",
    "reference": True,
    "importedFrom": {"domain": "Sales", "uri": "http://src#Client"},
}
LOCAL = {"name": "Order", "uri": "http://o#Order"}
CLASSES = [VIRTUAL, LOCAL]
INDEX = {
    "classes": {"http://o#Client": VIRTUAL, "http://o#Order": LOCAL},
    "class_names": {"Client": VIRTUAL, "Order": LOCAL},
}


class TestRefuseEntityMapping:
    def test_refuses_virtual_class_by_uri_and_names_its_context(self):
        with pytest.raises(ValidationError, match="Client.*Sales"):
            ReferenceClass.refuse_entity_mapping(CLASSES, "http://o#Client")

    def test_refuses_virtual_class_by_name(self):
        with pytest.raises(ValidationError, match="Sales"):
            ReferenceClass.refuse_entity_mapping(CLASSES, "Client")

    def test_local_class_is_allowed(self):
        ReferenceClass.refuse_entity_mapping(CLASSES, "http://o#Order")

    def test_empty_reference_is_allowed(self):
        ReferenceClass.refuse_entity_mapping(CLASSES, "")

    def test_unknown_source_context_falls_back_to_generic_message(self):
        cls = {"name": "Client", "uri": "http://o#Client", "reference": True}
        with pytest.raises(ValidationError, match="another context"):
            ReferenceClass.refuse_entity_mapping([cls], "http://o#Client")


class TestVirtualEndpoint:
    def test_finds_virtual_class_by_uri(self):
        assert ReferenceClass.virtual_endpoint(INDEX, "http://o#Client", "") is VIRTUAL

    def test_finds_virtual_class_by_label_when_uri_is_missing(self):
        assert ReferenceClass.virtual_endpoint(INDEX, "", "Client") is VIRTUAL

    def test_local_class_is_not_virtual(self):
        assert ReferenceClass.virtual_endpoint(INDEX, "http://o#Order", "Order") is None

    def test_unknown_endpoint_is_not_virtual(self):
        assert ReferenceClass.virtual_endpoint(INDEX, "http://o#Ghost", "Ghost") is None


class TestEndpointCheck:
    def test_resolved_endpoint_names_the_entity(self):
        resolved = {"ontology_class": "http://o#Order", "ontology_class_label": "Order"}
        check = ReferenceClass.endpoint_check("target", resolved, INDEX, "http://o#Order", "Order")
        assert check == {
            "check": "target_entity",
            "status": "ok",
            "detail": "Resolves to entity 'Order'",
        }

    def test_virtual_endpoint_is_ok_and_names_its_context(self):
        check = ReferenceClass.endpoint_check("source", None, INDEX, "http://o#Client", "Client")
        assert check["check"] == "source_entity"
        assert check["status"] == "ok"
        assert check["detail"] == "Virtual entity 'Client' (mapped in Sales)"

    def test_missing_endpoint_is_an_error(self):
        check = ReferenceClass.endpoint_check("target", None, INDEX, "http://o#Ghost", "Ghost")
        assert check["status"] == "error"
        assert check["detail"] == "Target entity 'Ghost' not found in entity mappings"

    def test_missing_endpoint_without_any_reference_is_reported_as_empty(self):
        check = ReferenceClass.endpoint_check("source", None, INDEX, "", "")
        assert check["status"] == "error"
        assert "'(empty)'" in check["detail"]
