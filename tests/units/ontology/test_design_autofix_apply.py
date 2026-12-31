"""Unit tests for Design Autofix apply engine."""

from __future__ import annotations

import copy

import pytest

pytestmark = pytest.mark.unit

from back.objects.ontology.autofix_apply import (  # noqa: E402
    apply_operations,
    undo_last_autofix,
)
from back.objects.ontology.autofix_ops import make_operation  # noqa: E402

BASE = "http://test.org/ontology#"


def _load_minimal(ps):
    ps._data["ontology"].update(
        {
            "base_uri": BASE,
            "name": "test",
            "classes": [
                {
                    "name": "Payment",
                    "uri": BASE + "Payment",
                    "label": "Payment",
                    "dataProperties": [],
                },
                {
                    "name": "Invoice",
                    "uri": BASE + "Invoice",
                    "label": "Invoice",
                    "parent": "Ghost",
                    "dataProperties": [],
                },
            ],
            "properties": [
                {
                    "name": "paymentmethod",
                    "uri": BASE + "paymentmethod",
                    "type": "DatatypeProperty",
                    "label": "paymentmethod",
                    "domain": "",
                },
                {
                    "name": "hasOrder",
                    "uri": BASE + "hasOrder",
                    "type": "ObjectProperty",
                    "domain": "Payment",
                    "range": "Invoice",
                },
            ],
            "groups": [{"name": "G1", "members": ["Missing", "Payment"]}],
        }
    )
    ps._data["assignment"]["entities"] = [
        {"ontology_class": BASE + "Payment", "table": "payments"}
    ]
    ps._data["assignment"]["relationships"] = []


def test_attach_attribute_updates_domain_and_dataproperties(domain_session):
    _load_minimal(domain_session)
    op = make_operation(
        op="attach_attribute",
        target={"kind": "attribute", "name": "paymentmethod"},
        params={"entity": "Payment"},
        rationale="test",
        source="ai",
        finding_id="DC-W03:attribute:paymentmethod",
    )
    result = apply_operations(domain_session, [op])
    assert result["success"]
    prop = next(
        p for p in domain_session.get_properties() if p["name"] == "paymentmethod"
    )
    assert prop["domain"] == "Payment"
    cls = next(c for c in domain_session.get_classes() if c["name"] == "Payment")
    assert any(a["name"] == "paymentmethod" for a in cls.get("dataProperties", []))


def test_remove_property_prunes(domain_session):
    _load_minimal(domain_session)
    # Attach first so dataProperties has it, then remove.
    apply_operations(
        domain_session,
        [
            make_operation(
                op="attach_attribute",
                target={"kind": "attribute", "name": "paymentmethod"},
                params={"entity": "Payment"},
                rationale="t",
                source="ai",
                finding_id="f1",
            )
        ],
    )
    result = apply_operations(
        domain_session,
        [
            make_operation(
                op="remove_property",
                target={"kind": "attribute", "name": "paymentmethod"},
                rationale="t",
                source="fallback",
                finding_id="f2",
            )
        ],
    )
    assert result["success"]
    assert all(p["name"] != "paymentmethod" for p in domain_session.get_properties())
    cls = next(c for c in domain_session.get_classes() if c["name"] == "Payment")
    assert all(a["name"] != "paymentmethod" for a in cls.get("dataProperties", []))


def test_clear_parent(domain_session):
    _load_minimal(domain_session)
    result = apply_operations(
        domain_session,
        [
            make_operation(
                op="clear_parent",
                target={"kind": "class", "name": "Invoice"},
                rationale="broken",
                source="rule",
                finding_id="DC-E01:class:Invoice",
            )
        ],
    )
    assert result["success"]
    inv = next(c for c in domain_session.get_classes() if c["name"] == "Invoice")
    assert not inv.get("parent")


def test_rename_remaps_mappings(domain_session):
    _load_minimal(domain_session)
    result = apply_operations(
        domain_session,
        [
            make_operation(
                op="rename",
                target={"kind": "class", "name": "Payment"},
                params={"new_name": "Payout"},
                rationale="rename",
                source="rule",
                finding_id="DC-I02:class:Payment",
            )
        ],
    )
    assert result["success"]
    assert any(c["name"] == "Payout" for c in domain_session.get_classes())
    assert domain_session.get_entity_mappings()[0]["ontology_class"] == BASE + "Payout"
    assert result["uri_renames"]["classes"].get(BASE + "Payment") == BASE + "Payout"


def test_stale_target_rejected(domain_session):
    _load_minimal(domain_session)
    result = apply_operations(
        domain_session,
        [
            make_operation(
                op="clear_parent",
                target={"kind": "class", "name": "Gone"},
                rationale="stale",
                source="rule",
                finding_id="DC-E01:class:Gone",
            )
        ],
    )
    assert result["success"] is False
    # Original data untouched
    assert any(c["name"] == "Invoice" for c in domain_session.get_classes())


def test_atomic_no_partial_apply(domain_session):
    _load_minimal(domain_session)
    before = copy.deepcopy(domain_session.get_classes())
    result = apply_operations(
        domain_session,
        [
            make_operation(
                op="clear_parent",
                target={"kind": "class", "name": "Invoice"},
                rationale="ok",
                source="rule",
                finding_id="f1",
            ),
            make_operation(
                op="clear_parent",
                target={"kind": "class", "name": "Gone"},
                rationale="fail",
                source="rule",
                finding_id="f2",
            ),
        ],
    )
    assert result["success"] is False
    assert domain_session.get_classes() == before


def test_attach_duplicate_rejected(domain_session):
    _load_minimal(domain_session)
    op = make_operation(
        op="attach_attribute",
        target={"kind": "attribute", "name": "paymentmethod"},
        params={"entity": "Payment"},
        rationale="t",
        source="ai",
        finding_id="f1",
    )
    assert apply_operations(domain_session, [op])["success"]
    result = apply_operations(domain_session, [op])
    assert result["success"] is False
    assert "already" in result["error"].lower()


def _set_domain_op(prop_name: str, entity: str, kind: str = "attribute"):
    return make_operation(
        op="set_domain",
        target={"kind": kind, "name": prop_name},
        params={"domain": entity},
        rationale="t",
        source="ai",
        finding_id=f"DC-W03:{kind}:{prop_name}",
    )


def _owned_attrs(domain_session, entity: str) -> list[str]:
    cls = next(c for c in domain_session.get_classes() if c["name"] == entity)
    return [a["name"] for a in cls.get("dataProperties", [])]


def test_set_domain_on_attribute_lists_it_under_entity(domain_session):
    _load_minimal(domain_session)
    result = apply_operations(
        domain_session, [_set_domain_op("paymentmethod", "Payment")]
    )
    assert result["success"]
    prop = next(
        p for p in domain_session.get_properties() if p["name"] == "paymentmethod"
    )
    assert prop["domain"] == "Payment"
    assert _owned_attrs(domain_session, "Payment") == ["paymentmethod"]


def test_set_domain_on_attribute_moves_it_from_previous_owner(domain_session):
    _load_minimal(domain_session)
    apply_operations(domain_session, [_set_domain_op("paymentmethod", "Payment")])
    result = apply_operations(
        domain_session, [_set_domain_op("paymentmethod", "Invoice")]
    )
    assert result["success"]
    assert _owned_attrs(domain_session, "Payment") == []
    assert _owned_attrs(domain_session, "Invoice") == ["paymentmethod"]


def test_set_domain_on_attribute_is_idempotent(domain_session):
    _load_minimal(domain_session)
    op = _set_domain_op("paymentmethod", "Payment")
    assert apply_operations(domain_session, [op])["success"]
    assert apply_operations(domain_session, [op])["success"]
    assert _owned_attrs(domain_session, "Payment") == ["paymentmethod"]


def test_set_domain_on_relationship_leaves_dataproperties_alone(domain_session):
    _load_minimal(domain_session)
    result = apply_operations(
        domain_session,
        [_set_domain_op("hasOrder", "Invoice", kind="property")],
    )
    assert result["success"]
    prop = next(p for p in domain_session.get_properties() if p["name"] == "hasOrder")
    assert prop["domain"] == "Invoice"
    assert _owned_attrs(domain_session, "Payment") == []
    assert _owned_attrs(domain_session, "Invoice") == []


def test_set_domain_unknown_entity_rejected(domain_session):
    _load_minimal(domain_session)
    result = apply_operations(
        domain_session, [_set_domain_op("paymentmethod", "Ghost")]
    )
    assert result["success"] is False
    assert "Ghost" in result["error"]
    assert _owned_attrs(domain_session, "Payment") == []


def test_remove_group_member(domain_session):
    _load_minimal(domain_session)
    result = apply_operations(
        domain_session,
        [
            make_operation(
                op="remove_group_member",
                target={"kind": "group", "name": "G1"},
                params={"group": "G1", "member": "Missing"},
                rationale="t",
                source="rule",
                finding_id="DC-E04:group:G1",
            )
        ],
    )
    assert result["success"]
    group = next(g for g in domain_session.groups if g["name"] == "G1")
    assert group["members"] == ["Payment"]


# -- Sanity Checks behaviour is unchanged by the Evolve ops -------------------


def _op(op, kind, name, **params):
    return make_operation(
        op=op,
        target={"kind": kind, "name": name},
        params=params,
        rationale="t",
        source="rule",
        finding_id=f"f:{op}:{name}",
    )


_REL_MAPPING = {
    "property": BASE + "hasOrder",
    "source_class": BASE + "Payment",
    "target_class": BASE + "Invoice",
    "sql_query": "SELECT 1",
    "source_id_column": "a",
    "target_id_column": "b",
}


@pytest.mark.parametrize(
    "op",
    [
        # make_operation refuses Evolve ops too, so build them by hand.
        {
            "op": "add_relationship",
            "target": {"kind": "relationship", "name": "paidBy"},
            "params": {"uri": BASE + "paidBy", "domain": "Payment", "range": "Invoice"},
        },
        {
            "op": "set_relationship_mapping",
            "target": {"kind": "relationship", "name": "hasOrder"},
            "params": {
                "sql_query": "SELECT 2",
                "source_id_column": "x",
                "target_id_column": "y",
            },
        },
    ],
)
def test_sanity_checks_cannot_apply_evolve_ops(domain_session, op):
    _load_minimal(domain_session)
    domain_session._data["assignment"]["relationships"] = [dict(_REL_MAPPING)]
    before = copy.deepcopy(domain_session._data)
    result = apply_operations(domain_session, [op])
    assert result["success"] is False
    assert result["error"] == f"Unknown operation: {op['op']}"
    assert domain_session._data == before


def test_sanity_checks_ops_apply_in_order_and_keep_relationship_remaps(
    domain_session,
):
    _load_minimal(domain_session)
    domain_session._data["assignment"]["relationships"] = [dict(_REL_MAPPING)]
    result = apply_operations(
        domain_session,
        [
            _op("rename", "class", "Payment", new_name="Payout"),
            _op("set_description", "class", "Payout", description="renamed first"),
        ],
    )
    assert result["success"], result
    payout = next(c for c in domain_session.get_classes() if c["name"] == "Payout")
    assert payout["description"] == "renamed first"
    (mapping,) = domain_session.get_relationship_mappings()
    # Only the rename's URI remap touches the relationship mapping.
    assert mapping["source_class"] == BASE + "Payout"
    assert mapping["sql_query"] == "SELECT 1"

    _load_minimal(domain_session)
    reversed_order = apply_operations(
        domain_session,
        [
            _op("set_description", "class", "Payout", description="too early"),
            _op("rename", "class", "Payment", new_name="Payout"),
        ],
    )
    assert reversed_order["success"] is False


def test_apply_records_audit_trail_and_undo_restores_uris_and_mappings(domain_session):
    _load_minimal(domain_session)
    domain_session._data["change_log"] = []
    op = make_operation(
        op="rename",
        target={"kind": "class", "name": "Payment"},
        params={"new_name": "Payout"},
        rationale="Disambiguate URI",
        source="rule",
        finding_id="DC-E06:class:Payment",
    )
    res = apply_operations(domain_session, [op])
    assert res["success"]
    assert res["can_undo"] is True

    # Audit trail entry recorded
    log = domain_session._data.get("change_log", [])
    assert len(log) == 1
    assert log[0]["action"] == "autofix_apply"
    assert log[0]["entity_ref"] == "DC-E06"
    assert log[0]["source"] == "user"
    assert log[0]["meta"]["rule"] == "DC-E06"
    assert log[0]["meta"]["uri_renames"]["classes"] == {
        BASE + "Payment": BASE + "Payout"
    }

    # Mapping URI was remapped on apply
    assert domain_session.get_entity_mappings()[0]["ontology_class"] == BASE + "Payout"

    # Undo restores original class name, URI, and entity mapping
    undo_res = undo_last_autofix(domain_session)
    assert undo_res["success"] is True
    assert undo_res["undone"] == 1
    assert undo_res["rule"] == "DC-E06"
    assert any(c["name"] == "Payment" and c["uri"] == BASE + "Payment" for c in domain_session.get_classes())
    assert domain_session.get_entity_mappings()[0]["ontology_class"] == BASE + "Payment"

    # Undo also records an audit trail entry
    assert len(domain_session._data["change_log"]) == 2
    assert domain_session._data["change_log"][1]["action"] == "autofix_undo"

    # Second undo fails cleanly
    second = undo_last_autofix(domain_session)
    assert second["success"] is False
