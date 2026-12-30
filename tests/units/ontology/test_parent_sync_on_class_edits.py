"""Deleting or renaming an entity must keep ``subClassOf`` parents consistent (no DC-E01).

A child whose parent was deleted must lose the parent instead of keeping a
dangling reference. A renamed parent must be followed by its children. Parents
that were already dangling before a save are kept, so Sanity Checks still reports them.
"""

import pytest

from back.objects.ontology.DesignChecks import DesignChecks
from back.objects.ontology.Ontology import Ontology

pytestmark = pytest.mark.unit

BASE = "http://x.org#"


@pytest.fixture
def session(domain_session):
    domain_session.ontology["classes"] = [
        {"name": "Contact", "uri": f"{BASE}Contact", "parent": "", "parent_uri": ""},
        {"name": "Customer", "uri": f"{BASE}Customer",
         "parent": "Contact", "parent_uri": f"{BASE}Contact"},
        {"name": "Order", "uri": f"{BASE}Order",
         "parent": "Contact", "parent_uri": f"{BASE}Contact"},
    ]
    domain_session.ontology["properties"] = []
    domain_session.ontology["groups"] = []
    return domain_session


def _save(session, classes):
    config = {"base_uri": BASE, "classes": [dict(c) for c in classes], "properties": []}
    return Ontology(session).save_ontology_config_from_editor({"config": config})


def _parents(session):
    return {c["name"]: (c.get("parent"), c.get("parent_uri")) for c in session.get_classes()}


def _broken_parent_findings(session):
    report = DesignChecks.run(session.get_classes(), session.get_properties(), session.groups)
    return [f for f in report["findings"] if f["rule"] == "DC-E01"]


class TestParentSyncOnSave:
    def test_deleting_a_parent_clears_its_children_parent(self, session):
        remaining = [c for c in session.get_classes() if c["name"] != "Contact"]
        _save(session, remaining)
        assert _parents(session) == {"Customer": ("", ""), "Order": ("", "")}
        assert _broken_parent_findings(session) == []

    def test_deleting_a_child_leaves_siblings_parent_untouched(self, session):
        remaining = [c for c in session.get_classes() if c["name"] != "Order"]
        _save(session, remaining)
        assert _parents(session)["Customer"] == ("Contact", f"{BASE}Contact")

    def test_renaming_a_parent_is_followed_by_its_children(self, session):
        classes = [dict(c) for c in session.get_classes()]
        for c in classes:
            if c["name"] == "Contact":
                c["name"] = "Person"
                c["localName"] = "Person"
        _save(session, classes)
        assert _parents(session)["Customer"] == ("Person", f"{BASE}Person")
        assert _parents(session)["Order"] == ("Person", f"{BASE}Person")
        assert _broken_parent_findings(session) == []

    def test_dangling_parent_present_before_the_save_is_kept(self, session):
        session.ontology["classes"][2]["parent"] = "Ghost"
        session.ontology["classes"][2]["parent_uri"] = ""
        _save(session, session.get_classes())
        assert _parents(session)["Order"] == ("Ghost", "")
        assert [f["name"] for f in _broken_parent_findings(session)] == ["Order"]


class TestParentSyncOnDelete:
    def test_delete_class_by_uri_clears_children_parent(self, session):
        Ontology(session).delete_class_by_uri(f"{BASE}Contact")
        assert _parents(session) == {"Customer": ("", ""), "Order": ("", "")}
        assert _broken_parent_findings(session) == []
