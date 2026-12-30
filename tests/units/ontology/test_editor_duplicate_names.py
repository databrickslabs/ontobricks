"""Editor refuses names that differ only by case, as the Studio does (#285)."""

import pytest

from back.core.errors import ValidationError
from back.objects.ontology import Editor

pytestmark = pytest.mark.unit

BASE = "http://o#"


@pytest.fixture
def session(domain_session):
    domain_session.ontology["classes"] = [
        {"name": "Agent", "uri": f"{BASE}Agent", "label": "Agent"},
        {"name": "Order", "uri": f"{BASE}Order", "label": "Order"},
    ]
    domain_session.ontology["properties"] = [
        {"name": "places", "uri": f"{BASE}places", "label": "places", "type": "ObjectProperty"},
        {"name": "ships", "uri": f"{BASE}ships", "label": "ships", "type": "ObjectProperty"},
    ]
    return domain_session


def test_add_class_refuses_a_name_differing_only_by_case(session):
    with pytest.raises(ValidationError, match="name already exists"):
        Editor(session).add_class({"name": "agent", "uri": "http://other#agent"})


def test_add_property_refuses_a_name_differing_only_by_case(session):
    with pytest.raises(ValidationError, match="name already exists"):
        Editor(session).add_property({"name": "Places", "uri": "http://other#Places"})


def test_renaming_a_class_to_another_name_in_other_case_is_refused(session):
    with pytest.raises(ValidationError, match="name already exists"):
        Editor(session).update_class({"uri": f"{BASE}Order", "name": "AGENT"})


def test_renaming_a_property_to_another_name_in_other_case_is_refused(session):
    with pytest.raises(ValidationError, match="name already exists"):
        Editor(session).update_property({"uri": f"{BASE}ships", "name": "PLACES"})


def test_a_class_may_change_the_case_of_its_own_name(session):
    result = Editor(session).update_class({"uri": f"{BASE}Agent", "name": "AGENT"})
    assert result["class"]["name"] == "AGENT"


def test_a_property_may_change_the_case_of_its_own_name(session):
    result = Editor(session).update_property({"uri": f"{BASE}places", "name": "Places"})
    assert result["property"]["name"] == "Places"


def test_a_new_distinct_name_is_accepted(session):
    result = Editor(session).add_class({"name": "Customer", "uri": f"{BASE}Customer"})
    assert result["class"]["uri"] == f"{BASE}Customer"
