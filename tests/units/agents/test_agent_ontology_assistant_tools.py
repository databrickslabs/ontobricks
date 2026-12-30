"""Unit tests for all 16 tool handlers in ``agents.agent_ontology_assistant.tools``."""

from __future__ import annotations

import json

from agents.agent_ontology_assistant.tools import (
    TOOL_DEFINITIONS,
    TOOL_HANDLERS,
    tool_add_attribute,
    tool_add_entity,
    tool_add_relationship,
    tool_copy_entity_from_context,
    tool_find_entity_matches,
    tool_get_ontology_classes,
    tool_get_ontology_properties,
    tool_link_entity_from_context,
    tool_propose_options,
    tool_remove_attribute,
    tool_remove_entity,
    tool_remove_relationship,
    tool_rename_entity,
    tool_set_inheritance,
    tool_update_entity,
    tool_update_relationship,
)
from agents.tools.context import ToolContext


def _ctx(
    classes=None,
    properties=None,
    base_uri="http://example.org/onto#",
    entity_match_finder=None,
    entity_importer=None,
) -> ToolContext:
    return ToolContext(
        host="https://workspace",
        token="token",
        ontology_classes=list(classes) if classes is not None else [],
        ontology_properties=list(properties) if properties is not None else [],
        ontology_base_uri=base_uri,
        entity_match_finder=entity_match_finder,
        entity_importer=entity_importer,
    )


def _sample_classes():
    return [
        {
            "uri": "http://example.org/onto#Customer",
            "name": "Customer",
            "label": "Customer",
            "description": "A buyer.",
            "parent": "",
            "emoji": "👤",
            "dataProperties": [{"name": "email", "range": "xsd:string"}],
        },
        {
            "uri": "http://example.org/onto#Order",
            "name": "Order",
            "label": "Order",
            "description": "A purchase.",
            "parent": "",
            "emoji": "🧾",
            "dataProperties": [],
        },
        {
            "uri": "http://example.org/onto#VIPCustomer",
            "name": "VIPCustomer",
            "label": "VIP Customer",
            "description": "",
            "parent": "Customer",
            "emoji": "⭐",
            "dataProperties": [],
            "reference": True,
            "importedFrom": {"domain": "CRM", "version": "2"},
        },
    ]


def _sample_properties():
    return [
        {
            "uri": "http://example.org/onto#placedBy",
            "name": "placedBy",
            "label": "placed by",
            "description": "",
            "domain": "Order",
            "range": "Customer",
            "direction": "forward",
            "type": "ObjectProperty",
        }
    ]


# =====================================================
# Tool registry parity
# =====================================================


def test_tool_definitions_and_handlers_are_in_sync():
    defined = {td["function"]["name"] for td in TOOL_DEFINITIONS}
    handled = set(TOOL_HANDLERS.keys())
    assert defined == handled
    assert len(defined) == 16


# =====================================================
# Read & lookup tools
# =====================================================


def test_get_ontology_classes_includes_attributes_and_provenance():
    ctx = _ctx(classes=_sample_classes())
    data = json.loads(tool_get_ontology_classes(ctx))
    assert data["count"] == 3
    by_name = {c["name"]: c for c in data["classes"]}
    assert by_name["Customer"]["dataProperties"] == ["email"]
    assert by_name["Customer"]["reference"] is False
    assert by_name["Customer"]["importedFrom"] is None
    assert by_name["VIPCustomer"]["reference"] is True
    assert by_name["VIPCustomer"]["importedFrom"] == {"domain": "CRM", "version": "2"}
    assert ctx.ontology_dirty is False


def test_get_ontology_properties_returns_all_relationships():
    ctx = _ctx(properties=_sample_properties())
    data = json.loads(tool_get_ontology_properties(ctx))
    assert data["count"] == 1
    assert data["properties"][0]["name"] == "placedBy"
    assert data["properties"][0]["domain"] == "Order"
    assert data["properties"][0]["range"] == "Customer"
    assert ctx.ontology_dirty is False


def test_find_entity_matches_rejects_blank_name():
    ctx = _ctx(classes=_sample_classes())
    data = json.loads(tool_find_entity_matches(ctx, name="   "))
    assert "error" in data


def test_find_entity_matches_groups_by_context_and_checks_local_case_insensitively():
    matches = [
        {"domain": "CRM", "version": "2", "name": "Customer", "attributes": 5, "emoji": "🏢"},
        {"domain": "CRM", "version": "1", "name": "Customer", "attributes": 3},
        {"domain": "Billing", "version": "1", "name": "Customer", "attributes": 2},
        {"domain": "", "version": "1", "name": "Ignored"},
    ]
    ctx = _ctx(classes=_sample_classes(), entity_match_finder=lambda _n: matches)
    data = json.loads(tool_find_entity_matches(ctx, name="customer"))
    assert data["exists_locally"] is True
    assert data["local_name"] == "Customer"
    assert data["match_count"] == 4
    assert [g["domain"] for g in data["other_contexts"]] == ["CRM", "Billing"]
    assert [v["version"] for v in data["other_contexts"][0]["versions"]] == ["2", "1"]


def test_find_entity_matches_reports_lookup_error_without_raising():
    def _boom(_n):
        raise RuntimeError("registry offline")

    ctx = _ctx(classes=_sample_classes(), entity_match_finder=_boom)
    data = json.loads(tool_find_entity_matches(ctx, name="Shipment"))
    assert data["exists_locally"] is False
    assert data["other_contexts"] == []
    assert "registry offline" in data["lookup_error"]


# =====================================================
# Interaction tool: propose_options
# =====================================================


def test_propose_options_validates_and_caps_at_eight():
    ctx = _ctx()
    err = json.loads(tool_propose_options(ctx, question="Pick?", options=["", "  "]))
    assert "error" in err
    assert ctx.assistant_options is None

    res = json.loads(
        tool_propose_options(
            ctx,
            question="  Pick one? ",
            options=[f"Opt {i}" for i in range(12)],
            multi=True,
        )
    )
    assert res == {"success": True, "count": 8}
    assert ctx.assistant_options == {
        "question": "Pick one?",
        "options": [f"Opt {i}" for i in range(8)],
        "multi": True,
    }


# =====================================================
# Cross-context link & copy tools
# =====================================================


def test_link_and_copy_entity_from_context_require_importer():
    ctx = _ctx()
    res = json.loads(
        tool_link_entity_from_context(
            ctx, source_domain="CRM", source_version="2", entity_name="Org"
        )
    )
    assert "error" in res
    assert ctx.ontology_dirty is False


def test_link_entity_from_context_updates_ctx_and_marks_dirty():
    seen = []

    def _importer(action, dom, ver, name, new_name):
        seen.append((action, dom, ver, name, new_name))
        return {
            "linked": [name],
            "imported": [],
            "skipped": [],
            "relationships": [],
            "classes": [{"name": name, "reference": True}],
            "properties": [],
        }

    ctx = _ctx(entity_importer=_importer)
    res = json.loads(
        tool_link_entity_from_context(
            ctx, source_domain="CRM", source_version="2", entity_name="Organization"
        )
    )
    assert res["success"] is True
    assert res["action"] == "link"
    assert res["linked"] == ["Organization"]
    assert seen == [("link", "CRM", "2", "Organization", "")]
    assert ctx.ontology_classes == [{"name": "Organization", "reference": True}]
    assert ctx.ontology_dirty is True


def test_copy_entity_from_context_handles_rename_and_importer_errors():
    def _importer(action, dom, ver, name, new_name):
        if name == "Boom":
            raise ValueError("version missing")
        if name == "Err":
            return {"error": "conflict"}
        return {
            "imported": [new_name or name],
            "linked": [],
            "skipped": [],
            "relationships": [],
            "classes": [{"name": new_name or name}],
            "properties": [],
        }

    ctx = _ctx(entity_importer=_importer)
    assert "version missing" in json.loads(
        tool_copy_entity_from_context(ctx, source_domain="CRM", source_version="1", entity_name="Boom")
    )["error"]
    assert "conflict" in json.loads(
        tool_copy_entity_from_context(ctx, source_domain="CRM", source_version="1", entity_name="Err")
    )["error"]
    assert ctx.ontology_dirty is False

    ok = json.loads(
        tool_copy_entity_from_context(
            ctx, source_domain="CRM", source_version="2", entity_name="Organization", new_name="Partner"
        )
    )
    assert ok["success"] is True
    assert ok["imported"] == ["Partner"]
    assert ctx.ontology_classes == [{"name": "Partner"}]
    assert ctx.ontology_dirty is True


# =====================================================
# Entity mutation tools
# =====================================================


def test_add_entity_creates_class_and_rejects_duplicate():
    ctx = _ctx(classes=_sample_classes())
    ok = json.loads(tool_add_entity(ctx, name="Shipment", description="A delivery."))
    assert ok == {"success": True, "entity": "Shipment"}
    assert ctx.ontology_dirty is True
    added = next(c for c in ctx.ontology_classes if c["name"] == "Shipment")
    assert added["uri"] == "http://example.org/onto#Shipment"
    assert added["label"] == "Shipment"

    dup = json.loads(tool_add_entity(ctx, name="Shipment"))
    assert "already exists" in dup["error"]


def test_remove_entity_cascades_relationships_and_clears_child_parent():
    ctx = _ctx(classes=_sample_classes(), properties=_sample_properties())
    assert "not found" in json.loads(tool_remove_entity(ctx, name="Ghost"))["error"]

    res = json.loads(tool_remove_entity(ctx, name="Customer"))
    assert res["success"] is True
    assert res["removed_relationships"] == ["placedBy"]
    assert [c["name"] for c in ctx.ontology_classes] == ["Order", "VIPCustomer"]
    assert ctx.ontology_properties == []
    vip = next(c for c in ctx.ontology_classes if c["name"] == "VIPCustomer")
    assert vip["parent"] == ""
    assert ctx.ontology_dirty is True


def test_rename_entity_updates_uri_relationships_and_inheritance():
    ctx = _ctx(classes=_sample_classes(), properties=_sample_properties())
    assert "not found" in json.loads(tool_rename_entity(ctx, old_name="Ghost", new_name="X"))["error"]
    assert "already exists" in json.loads(
        tool_rename_entity(ctx, old_name="Customer", new_name="Order")
    )["error"]

    res = json.loads(
        tool_rename_entity(ctx, old_name="Customer", new_name="Buyer", new_label="Buyer Account")
    )
    assert res == {"success": True, "old_name": "Customer", "new_name": "Buyer"}
    buyer = next(c for c in ctx.ontology_classes if c["name"] == "Buyer")
    assert buyer["uri"] == "http://example.org/onto#Buyer"
    assert buyer["label"] == "Buyer Account"
    assert ctx.ontology_properties[0]["range"] == "Buyer"
    vip = next(c for c in ctx.ontology_classes if c["name"] == "VIPCustomer")
    assert vip["parent"] == "Buyer"
    assert ctx.ontology_dirty is True


def test_update_entity_updates_only_provided_fields():
    ctx = _ctx(classes=_sample_classes())
    assert "not found" in json.loads(tool_update_entity(ctx, name="Ghost", label="X"))["error"]

    noop = json.loads(tool_update_entity(ctx, name="Order"))
    assert noop["updated_fields"] == []
    assert ctx.ontology_dirty is False

    res = json.loads(
        tool_update_entity(ctx, name="Order", description="Updated", emoji="📦")
    )
    assert res["updated_fields"] == ["description", "emoji"]
    order = next(c for c in ctx.ontology_classes if c["name"] == "Order")
    assert order["description"] == "Updated"
    assert order["emoji"] == "📦"
    assert ctx.ontology_dirty is True


# =====================================================
# Attribute tools
# =====================================================


def test_add_and_remove_attribute():
    ctx = _ctx(classes=_sample_classes())
    assert "not found" in json.loads(
        tool_add_attribute(ctx, entity_name="Ghost", attribute_name="id")
    )["error"]
    assert "already exists" in json.loads(
        tool_add_attribute(ctx, entity_name="Customer", attribute_name="email")
    )["error"]

    ok = json.loads(
        tool_add_attribute(
            ctx, entity_name="Order", attribute_name="totalAmount", attribute_type="xsd:decimal"
        )
    )
    assert ok == {"success": True, "entity": "Order", "attribute": "totalAmount"}
    assert ctx.ontology_dirty is True

    assert "not found" in json.loads(
        tool_remove_attribute(ctx, entity_name="Order", attribute_name="missing")
    )["error"]
    rem = json.loads(
        tool_remove_attribute(ctx, entity_name="Order", attribute_name="totalAmount")
    )
    assert rem["success"] is True
    order = next(c for c in ctx.ontology_classes if c["name"] == "Order")
    assert order["dataProperties"] == []


# =====================================================
# Relationship & inheritance tools
# =====================================================


def test_add_relationship_validates_endpoints():
    ctx = _ctx(classes=_sample_classes())
    assert "Domain entity" in json.loads(
        tool_add_relationship(ctx, name="has", domain="Ghost", range="Order")
    )["error"]
    assert "Range entity" in json.loads(
        tool_add_relationship(ctx, name="has", domain="Order", range="Ghost")
    )["error"]

    ok = json.loads(
        tool_add_relationship(ctx, name="owns", domain="Customer", range="Order")
    )
    assert ok == {"success": True, "relationship": "owns", "domain": "Customer", "range": "Order"}
    assert ctx.ontology_properties[0]["uri"] == "http://example.org/onto#owns"
    assert ctx.ontology_dirty is True


def test_remove_relationship_matches_exact_endpoints_when_given():
    props = [
        {"name": "linksTo", "domain": "Order", "range": "Customer"},
        {"name": "linksTo", "domain": "Customer", "range": "Order"},
    ]
    ctx = _ctx(classes=_sample_classes(), properties=props)
    assert "not found" in json.loads(tool_remove_relationship(ctx, name="missing"))["error"]

    res = json.loads(
        tool_remove_relationship(ctx, name="linksTo", domain="Order", range="Customer")
    )
    assert res == {"success": True, "removed_relationship": "linksTo", "count": 1}
    assert ctx.ontology_properties == [{"name": "linksTo", "domain": "Customer", "range": "Order"}]
    assert ctx.ontology_dirty is True


def test_update_relationship_renames_and_updates_fields():
    ctx = _ctx(classes=_sample_classes(), properties=_sample_properties())
    assert "not found" in json.loads(tool_update_relationship(ctx, name="missing"))["error"]

    noop = json.loads(tool_update_relationship(ctx, name="placedBy"))
    assert noop["updated_fields"] == []
    assert ctx.ontology_dirty is False

    res = json.loads(
        tool_update_relationship(
            ctx,
            name="placedBy",
            new_name="orderedBy",
            label="ordered by",
            description="Buyer of the order.",
            direction="reverse",
        )
    )
    assert res["success"] is True
    prop = ctx.ontology_properties[0]
    assert prop["name"] == "orderedBy"
    assert prop["uri"] == "http://example.org/onto#orderedBy"
    assert prop["label"] == "ordered by"
    assert prop["direction"] == "reverse"
    assert ctx.ontology_dirty is True


def test_set_inheritance_sets_and_clears_parent():
    ctx = _ctx(classes=_sample_classes())
    assert "not found" in json.loads(
        tool_set_inheritance(ctx, child="Ghost", parent="Customer")
    )["error"]
    assert "Parent entity" in json.loads(
        tool_set_inheritance(ctx, child="Order", parent="Ghost")
    )["error"]

    ok = json.loads(tool_set_inheritance(ctx, child="Order", parent="Customer"))
    assert ok == {"success": True, "child": "Order", "old_parent": "", "new_parent": "Customer"}
    cleared = json.loads(tool_set_inheritance(ctx, child="Order", parent=""))
    assert cleared == {"success": True, "child": "Order", "old_parent": "Customer", "new_parent": ""}
    assert ctx.ontology_dirty is True
