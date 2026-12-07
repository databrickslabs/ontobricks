"""Derived bridge of a reference class (Studio "Link to source")."""

from unittest.mock import MagicMock, patch

import pytest

from back.objects.digitaltwin.node.NodeBridgeRegistry import NodeBridgeRegistry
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


def _source_bridge(**overrides):
    """A bridge as ``RegistryService.list_all_bridges`` reports it."""
    bridge = {
        "source_class": "Client",
        "source_class_uri": SNAPSHOT["uri"],
        "target_domain": "Support",
        "target_class_name": "Customer",
        "target_class_uri": "http://sup.org/onto#Customer",
        "label": "",
    }
    bridge.update(overrides)
    return bridge


class TestInheritedBridges:
    """A reference class also carries the bridges its source context declared."""

    def _inherit(self, bridges, cls=None, current="Finance"):
        return NodeBridgeRegistry.inherited(
            cls or _client(), current_domain=current, index={"Sales": bridges}
        )

    def test_source_bridge_is_inherited_with_its_origin(self):
        [bridge] = self._inherit([_source_bridge()])
        assert bridge["target_domain"] == "Support"
        assert bridge["target_class_name"] == "Customer"
        assert bridge["inherited"] is True
        assert bridge["inherited_from"] == "Sales"
        # No invented label: the UIs then show "<class> — <context>".
        assert bridge["label"] == ""

    def test_authored_label_is_kept(self):
        [bridge] = self._inherit([_source_bridge(label="Support profile")])
        assert bridge["label"] == "Support profile"

    def test_bridge_back_to_the_current_context_is_skipped(self):
        assert self._inherit([_source_bridge(target_domain="Finance")]) == []

    def test_bridges_of_other_source_classes_are_skipped(self):
        other = _source_bridge(source_class="Order", source_class_uri="http://src.org/onto#Order")
        assert self._inherit([other]) == []

    def test_matches_by_name_when_the_snapshot_has_no_uri(self):
        cls = _client(importedFrom={**SNAPSHOT, "uri": ""})
        assert len(self._inherit([_source_bridge()], cls=cls)) == 1

    def test_local_class_inherits_nothing(self):
        cls = {"name": "Client", "uri": "x"}
        assert self._inherit([_source_bridge()], cls=cls) == []

    def test_no_index_means_nothing_inherited(self):
        assert NodeBridgeRegistry.inherited(
            _client(), current_domain="Finance", index=None
        ) == []

    def test_listing_appends_inherited_after_the_derived_bridge(self):
        inherited = self._inherit([_source_bridge()])
        entries = NodeContextService.class_bridge_entries(_client(), inherited)
        assert [e["target_domain"] for e in entries] == ["Sales", "Support"]

    def test_inherited_never_duplicates_a_manual_bridge(self):
        manual = {"target_domain": "Support", "target_class_name": "Customer", "label": "mine"}
        inherited = self._inherit([_source_bridge()])
        bridges = NodeContextService.bridges_for_entity(
            _client(bridges=[manual]), "42", inherited
        )
        assert [b["target_domain"] for b in bridges].count("Support") == 1
        assert bridges[0] == manual


class TestSourceBridgeIndex:
    def _svc(self, domains):
        svc = MagicMock()
        svc.list_all_bridges.return_value = (True, domains, "")
        return svc

    def _index(self, svc, classes=None):
        with patch.object(NodeBridgeRegistry, "registry_service", return_value=svc):
            return NodeBridgeRegistry.source_index(
                classes if classes is not None else [_client()],
                session_mgr=object(),
                settings=object(),
            )

    def test_only_the_referenced_source_domains_are_requested(self):
        svc = self._svc([{"name": "Sales", "bridges": [_source_bridge()]}])

        assert list(self._index(svc)) == ["Sales"]
        # Never the whole registry: just the contexts the reference classes name.
        svc.list_all_bridges.assert_called_once_with(["Sales"])

    def test_no_registry_read_without_reference_classes(self):
        svc = self._svc([])
        assert self._index(svc, classes=[{"name": "Local", "uri": "x"}]) == {}
        svc.list_all_bridges.assert_not_called()

    def test_registry_failure_soft_fails(self):
        svc = MagicMock()
        svc.list_all_bridges.side_effect = RuntimeError("down")
        assert self._index(svc) == {}

    def test_missing_registry_soft_fails(self):
        assert self._index(None) == {}


class TestForClasses:
    def test_maps_reference_classes_to_their_inherited_bridges(self):
        svc = MagicMock()
        svc.list_all_bridges.return_value = (
            True,
            [{"name": "Sales", "bridges": [_source_bridge()]}],
            "",
        )
        local = {"name": "Local", "uri": "x"}
        with patch.object(NodeBridgeRegistry, "registry_service", return_value=svc):
            result = NodeBridgeRegistry.for_classes(
                [_client(), local], "Finance", session_mgr=object(), settings=object()
            )
        assert list(result) == ["Client"]
        assert result["Client"][0]["target_domain"] == "Support"
