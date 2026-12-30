"""A virtual (reference) class belongs to another context: it cannot be edited here."""

import pytest

from back.core.errors import ValidationError
from back.objects.ontology.Editor import Editor

pytestmark = pytest.mark.unit

ORDER = "http://o#Order"
CUSTOMER = "http://o#Customer"


@pytest.fixture
def session(domain_session):
    domain_session.ontology["classes"] = [
        {"name": "Order", "uri": ORDER, "label": "Order", "reference": True,
         "importedFrom": {"domain": "Sales"}},
        {"name": "Customer", "uri": CUSTOMER, "label": "Customer"},
    ]
    domain_session.ontology["properties"] = []
    return domain_session


def _cls(session, uri):
    return next(c for c in session.ontology["classes"] if c["uri"] == uri)


def test_update_of_virtual_class_is_refused_and_names_its_context(session):
    with pytest.raises(ValidationError, match="Sales"):
        Editor(session).update_class({"uri": ORDER, "name": "Order", "label": "Changed"})
    assert _cls(session, ORDER)["label"] == "Order"


def test_update_of_virtual_class_keeps_nothing_saved(session, monkeypatch):
    calls = []
    monkeypatch.setattr(session, "save", lambda: calls.append(1))
    with pytest.raises(ValidationError):
        Editor(session).update_class({"uri": ORDER, "name": "Order", "label": "Changed"})
    assert calls == []


def test_local_class_can_still_be_updated(session):
    result = Editor(session).update_class(
        {"uri": CUSTOMER, "name": "Customer", "label": "Client"}
    )
    assert result["success"] is True
    assert _cls(session, CUSTOMER)["label"] == "Client"


def test_virtual_class_can_still_be_removed(session):
    Editor(session).delete_class_by_uri(ORDER)
    assert [c["name"] for c in session.ontology["classes"]] == ["Customer"]
