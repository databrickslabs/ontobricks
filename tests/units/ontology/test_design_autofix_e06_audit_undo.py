"""Dedicated unit tests for #258: DC-E06 autofix, audit trail, and single-step undo."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytestmark = pytest.mark.unit

from back.objects.ontology.DesignAutofix import DesignAutofix  # noqa: E402
from back.objects.ontology.DesignChecks import DesignChecks  # noqa: E402
from back.objects.ontology.autofix_apply import (  # noqa: E402
    apply_operations,
    undo_last_autofix,
)
from back.objects.ontology.autofix_ops import make_operation  # noqa: E402
from back.objects.ontology.autofix_rule_fixers import propose_rule_fix  # noqa: E402

BASE = "http://test.org/ontology#"


def _seed_domain(ps, *, classes=None, properties=None, groups=None, entities=None, relationships=None):
    ps._data["ontology"].update(
        {
            "base_uri": BASE,
            "name": "test",
            "classes": classes if classes is not None else [],
            "properties": properties if properties is not None else [],
            "groups": groups if groups is not None else [],
        }
    )
    ps._data["assignment"]["entities"] = entities if entities is not None else []
    ps._data["assignment"]["relationships"] = (
        relationships if relationships is not None else []
    )
    ps._data["change_log"] = []
    ps._data.pop("autofix_undo_snapshot", None)


# =====================================================================
# DC-E06 (Duplicate URI) rule fixer & end-to-end resolution
# =====================================================================


def test_e06_disambiguates_three_duplicate_classes():
    uri = BASE + "Customer"
    classes = [
        {"name": "Customer", "uri": uri, "dataProperties": []},
        {"name": "Client", "uri": uri, "dataProperties": []},
        {"name": "Buyer", "uri": uri, "dataProperties": []},
    ]
    finding = {"rule": "DC-E06", "kind": "class", "name": "Customer", "uri": uri}
    plan = propose_rule_fix(finding, classes, [], [])

    ops = plan["operations"]
    assert len(ops) == 2
    assert [(o["target"]["name"], o["params"]["new_name"]) for o in ops] == [
        ("Client", "Client_2"),
        ("Buyer", "Buyer_2"),
    ]


def test_e06_disambiguates_duplicate_property_and_attribute_uris():
    prop_uri = BASE + "linkedTo"
    props = [
        {"name": "linkedTo", "uri": prop_uri, "type": "ObjectProperty"},
        {"name": "relatedTo", "uri": prop_uri, "type": "ObjectProperty"},
    ]
    finding = {"rule": "DC-E06", "kind": "property", "name": "linkedTo", "uri": prop_uri}
    plan = propose_rule_fix(finding, [], props, [])
    assert len(plan["operations"]) == 1
    assert plan["operations"][0]["target"] == {"kind": "property", "name": "relatedTo"}
    assert plan["operations"][0]["params"]["new_name"] == "relatedTo_2"

    attr_uri = BASE + "code"
    attrs = [
        {"name": "code", "uri": attr_uri, "type": "DatatypeProperty"},
        {"name": "skuCode", "uri": attr_uri, "type": "DatatypeProperty"},
    ]
    attr_finding = {"rule": "DC-E06", "kind": "attribute", "name": "code", "uri": attr_uri}
    attr_plan = propose_rule_fix(attr_finding, [], attrs, [])
    assert len(attr_plan["operations"]) == 1
    assert attr_plan["operations"][0]["target"] == {"kind": "attribute", "name": "skuCode"}
    assert attr_plan["operations"][0]["params"]["new_name"] == "skuCode_2"


def test_e06_never_renames_an_item_whose_iri_is_reused():
    """#286: a rename would not change a reused IRI, so it cannot fix the duplicate."""
    uri = "http://purl.org/dc/terms/Agent"
    finding = {"rule": "DC-E06", "kind": "class", "name": "Agent", "uri": uri}
    plan = propose_rule_fix(
        finding, [{"name": "Agent", "uri": uri}, {"name": "Actor", "uri": uri}], [], [],
        base_uri=BASE,
    )
    assert plan["operations"] == []
    assert "reused" in plan["summary"]


def test_e06_renames_the_local_duplicate_not_the_imported_one():
    uri = BASE + "Agent"
    finding = {"rule": "DC-E06", "kind": "class", "name": "Actor", "uri": uri}
    plan = propose_rule_fix(
        finding,
        [{"name": "Actor", "uri": uri},
         {"name": "Agent", "uri": uri, "importedFrom": {"domain": "hr", "uri": uri}}],
        [], [], base_uri=BASE,
    )
    assert [o["target"]["name"] for o in plan["operations"]] == ["Actor"]


def test_e06_missing_uri_or_single_item_returns_empty_plan():
    no_uri = propose_rule_fix({"rule": "DC-E06", "kind": "class", "name": "A"}, [], [], [])
    assert no_uri["operations"] == []

    single = propose_rule_fix(
        {"rule": "DC-E06", "kind": "class", "name": "A", "uri": BASE + "A"},
        [{"name": "A", "uri": BASE + "A"}],
        [],
        [],
    )
    assert single["operations"] == []


def test_e06_end_to_end_check_propose_apply_clears_finding(domain_session):
    dup_uri = BASE + "Order"
    _seed_domain(
        domain_session,
        classes=[
            {"name": "Order", "uri": dup_uri, "dataProperties": []},
            {"name": "PurchaseOrder", "uri": dup_uri, "dataProperties": []},
        ],
    )

    before = DesignChecks.run(
        domain_session.get_classes(), domain_session.get_properties(), domain_session.groups
    )
    e06_before = [f for f in before["findings"] if f["rule"] == "DC-E06"]
    assert len(e06_before) == 1

    proposal = DesignAutofix.propose(
        e06_before,
        domain_session.get_classes(),
        domain_session.get_properties(),
        domain_session.groups,
        llm_available=False,
    )
    assert proposal["success"] is True

    applied = DesignAutofix.apply(domain_session, proposal["plan"]["operations"])
    assert applied["success"] is True

    after = DesignChecks.run(
        domain_session.get_classes(), domain_session.get_properties(), domain_session.groups
    )
    e06_after = [f for f in after["findings"] if f["rule"] == "DC-E06"]
    assert e06_after == []


# =====================================================================
# Audit trail recording
# =====================================================================


def test_audit_trail_marks_ai_ops_as_agent_source(domain_session):
    _seed_domain(
        domain_session,
        classes=[{"name": "Payment", "uri": BASE + "Payment", "dataProperties": []}],
        properties=[
            {
                "name": "amount",
                "uri": BASE + "amount",
                "type": "DatatypeProperty",
                "domain": "",
            }
        ],
    )
    op = make_operation(
        op="attach_attribute",
        target={"kind": "attribute", "name": "amount"},
        params={"entity": "Payment"},
        rationale="AI matched amount to Payment",
        source="ai",
        finding_id="DC-W03:attribute:amount",
    )
    res = apply_operations(domain_session, [op])
    assert res["success"] is True

    log = domain_session._data["change_log"]
    assert len(log) == 1
    assert log[0]["action"] == "autofix_apply"
    assert log[0]["source"] == "agent"
    assert log[0]["entity_ref"] == "DC-W03"
    assert log[0]["meta"]["applied"] == 1
    assert log[0]["meta"]["operations"][0]["op"] == "attach_attribute"


def test_failed_apply_does_not_record_audit_or_overwrite_snapshot(domain_session):
    _seed_domain(
        domain_session,
        classes=[{"name": "Payment", "uri": BASE + "Payment", "dataProperties": []}],
    )
    first_op = make_operation(
        op="set_label",
        target={"kind": "class", "name": "Payment"},
        params={"label": "Payment Label"},
        rationale="Set label",
        source="rule",
        finding_id="DC-W02:class:Payment",
    )
    assert apply_operations(domain_session, [first_op])["success"] is True
    assert len(domain_session._data["change_log"]) == 1

    bad_op = make_operation(
        op="rename",
        target={"kind": "class", "name": "NonExistent"},
        params={"new_name": "Other"},
        rationale="Invalid target",
        source="rule",
        finding_id="DC-I02:class:NonExistent",
    )
    failed = apply_operations(domain_session, [bad_op])
    assert failed["success"] is False
    # Audit log unchanged and original snapshot still intact
    assert len(domain_session._data["change_log"]) == 1
    assert domain_session._data["autofix_undo_snapshot"]["rule"] == "DC-W02"


# =====================================================================
# Single-step Undo
# =====================================================================


def test_undo_restores_groups_and_relationship_mappings(domain_session):
    _seed_domain(
        domain_session,
        classes=[
            {"name": "Payment", "uri": BASE + "Payment", "dataProperties": []},
            {"name": "Invoice", "uri": BASE + "Invoice", "dataProperties": []},
        ],
        properties=[
            {
                "name": "pays",
                "uri": BASE + "pays",
                "type": "ObjectProperty",
                "domain": "Payment",
                "range": "Invoice",
            }
        ],
        groups=[{"name": "Finance", "members": ["Payment", "Ghost"]}],
        entities=[{"ontology_class": BASE + "Payment", "table": "t_pay"}],
        relationships=[
            {
                "property": BASE + "pays",
                "source_class": BASE + "Payment",
                "target_class": BASE + "Invoice",
                "sql_query": "SELECT 1",
            }
        ],
    )

    ops = [
        make_operation(
            op="remove_group_member",
            target={"kind": "group", "name": "Finance"},
            params={"group": "Finance", "member": "Ghost"},
            rationale="Remove missing member",
            source="rule",
            finding_id="DC-E04:group:Finance",
        ),
        make_operation(
            op="rename",
            target={"kind": "class", "name": "Payment"},
            params={"new_name": "Payout"},
            rationale="Rename class",
            source="rule",
            finding_id="DC-E04:class:Payment",
        ),
    ]
    assert apply_operations(domain_session, ops)["success"] is True
    assert domain_session.groups[0]["members"] == ["Payout"]
    assert domain_session.get_relationship_mappings()[0]["source_class"] == BASE + "Payout"

    undone = DesignAutofix.undo(domain_session)
    assert undone["success"] is True
    assert undone["undone"] == 2
    assert undone["can_undo"] is False
    assert domain_session.groups[0]["members"] == ["Payment", "Ghost"]
    assert domain_session.get_entity_mappings()[0]["ontology_class"] == BASE + "Payment"
    assert domain_session.get_relationship_mappings()[0]["source_class"] == BASE + "Payment"


def test_single_step_undo_only_rolls_back_latest_batch(domain_session):
    _seed_domain(
        domain_session,
        classes=[{"name": "Payment", "uri": BASE + "Payment", "label": "v0", "dataProperties": []}],
    )
    op1 = make_operation(
        op="set_label",
        target={"kind": "class", "name": "Payment"},
        params={"label": "v1"},
        rationale="First",
        source="rule",
        finding_id="DC-W02:class:Payment",
    )
    op2 = make_operation(
        op="set_label",
        target={"kind": "class", "name": "Payment"},
        params={"label": "v2"},
        rationale="Second",
        source="rule",
        finding_id="DC-W02:class:Payment",
    )
    assert apply_operations(domain_session, [op1])["success"] is True
    assert apply_operations(domain_session, [op2])["success"] is True
    assert domain_session.get_classes()[0]["label"] == "v2"

    assert undo_last_autofix(domain_session)["success"] is True
    assert domain_session.get_classes()[0]["label"] == "v1"

    # No second undo available
    second = undo_last_autofix(domain_session)
    assert second["success"] is False
    assert domain_session.get_classes()[0]["label"] == "v1"


@pytest.mark.asyncio
async def test_undo_endpoint_400_when_empty(monkeypatch):
    from api.routers.internal import ontology as routes

    empty_domain = SimpleNamespace(
        _data={"ontology": {"classes": [], "properties": [], "groups": []}, "assignment": {}},
        save=MagicMock(),
    )
    monkeypatch.setattr(routes, "get_domain", lambda _mgr: empty_domain)

    resp = await routes.undo_design_autofix(session_mgr=object())
    payload = json.loads(resp.body)
    assert resp.status_code == 400
    assert payload["success"] is False
    assert "no auto-fix" in payload["error"].lower()
