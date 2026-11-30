"""Derived bridge of a reference class (Studio "Link to source")."""

import pytest

from back.objects.digitaltwin.node.NodeContextService import NodeContextService

pytestmark = pytest.mark.unit

SNAPSHOT = {
    "domain": "Sales",
    "version": "3",
    "uri": "http://src.org/onto#Client",
    "instance_base": "http://src.org/onto/",
    "segment": "Client",
}


def _client(**overrides):
    cls = {
        "name": "Client",
        "uri": "http://tgt.org/onto#Client",
        "reference": True,
        "importedFrom": dict(SNAPSHOT),
        "bridges": [],
    }
    cls.update(overrides)
    return cls


class TestReferenceBridge:
    def test_derived_bridge_points_at_source_context_with_exact_iri(self):
        bridge = NodeContextService.reference_bridge(_client(), local_id="42")
        assert bridge == {
            "target_domain": "Sales",
            "target_class_name": "Client",
            "target_class_uri": "http://src.org/onto#Client",
            "label": "Mapped in Sales",
            "auto": True,
            "instance_iri": "http://src.org/onto/Client/42",
        }

    def test_no_bridge_for_a_local_class(self):
        assert NodeContextService.reference_bridge({"name": "Client", "uri": "x"}, "42") is None

    def test_no_bridge_without_source_domain(self):
        cls = _client(importedFrom={"uri": "x"})
        assert NodeContextService.reference_bridge(cls, "42") is None

    def test_manual_bridge_to_same_class_wins(self):
        manual = {"target_domain": "Sales", "target_class_uri": "http://src.org/onto#Client",
                  "target_class_name": "Client", "label": "manual"}
        assert NodeContextService.reference_bridge(_client(bridges=[manual]), "42") is None

    def test_manual_bridge_to_other_class_does_not_suppress(self):
        other = {"target_domain": "Sales", "target_class_uri": "http://src.org/onto#Order",
                 "target_class_name": "Order"}
        bridge = NodeContextService.reference_bridge(_client(bridges=[other]), "42")
        assert bridge is not None and bridge["auto"] is True

    def test_listing_without_entity_has_no_instance_iri(self):
        bridge = NodeContextService.reference_bridge(_client())
        assert bridge["instance_iri"] == ""

    def test_class_bridge_entries_list_the_derived_bridge(self):
        entries = NodeContextService.class_bridge_entries(_client())
        assert [e["target_domain"] for e in entries] == ["Sales"]
        assert entries[0]["label"] == "Mapped in Sales"

    def test_bridges_for_entity_appends_derived_after_manual(self):
        manual = {"target_domain": "Ops", "target_class_name": "Site", "label": ""}
        bridges = NodeContextService.bridges_for_entity(_client(bridges=[manual]), "42")
        assert bridges[0] == manual
        assert bridges[-1]["auto"] is True


class TestBridgeSeed:
    def test_derived_bridge_seeds_on_exact_subject(self):
        bridge = {"auto": True, "instance_iri": "http://src.org/onto/Client/42"}
        where = NodeContextService._bridge_seed_where(bridge, "t", "Client", "42")
        assert where == " WHERE subject = 'http://src.org/onto/Client/42'"

    def test_manual_bridge_keeps_substring_seed(self):
        where = NodeContextService._bridge_seed_where({}, "t", "Client", "42")
        assert "subject IN (SELECT subject FROM t" in where
        assert "LIKE '%/42%'" in where

    def test_auto_bridge_without_iri_falls_back_to_substring(self):
        where = NodeContextService._bridge_seed_where({"auto": True}, "t", "Client", "42")
        assert "LIKE '%/42%'" in where
