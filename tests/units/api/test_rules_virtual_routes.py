"""Routes accept attribute reads on a virtual entity and refuse writes to it."""

import asyncio

import pytest

from back.core.errors import ValidationError

pytestmark = pytest.mark.unit

# Reads the virtual Customer's attribute: allowed.
READ_RULE = {
    "name": "VipCustomer",
    "antecedent": "Customer(?c) ^ placedOrder(?c, ?o) ^ loyaltyPoints(?c, ?lp) "
                  "^ builtin:greaterThanOrEqual(?lp, 1000)",
    "consequent": "Vip(?o)",
}
# Sets an attribute on the virtual Customer: refused.
WRITE_RULE = {
    "name": "TagCustomer",
    "antecedent": "Customer(?c)",
    "consequent": 'priority(?c, "high")',
}
RELATION_RULE = {
    "name": "HasOrder",
    "antecedent": "Customer(?c) ^ placedOrder(?c, ?o)",
    "consequent": "Vip(?o)",
}


class _Request:
    def __init__(self, payload):
        self._payload = payload

    async def json(self):
        return self._payload


@pytest.fixture
def ctx(monkeypatch, domain_session):
    from api.routers.internal import ontology as routes

    domain_session.ontology["classes"] = [
        {"name": "Customer", "uri": "http://tgt.org/onto#Customer", "reference": True,
         "importedFrom": {"domain": "Sales", "uri": "http://src.org/onto#Customer"},
         "dataProperties": []},
        {"name": "Order", "uri": "http://tgt.org/onto#Order", "dataProperties": []},
    ]
    domain_session.ontology["properties"] = [
        {"name": "placedOrder", "uri": "http://tgt.org/onto#placedOrder", "type": "ObjectProperty",
         "domain": "Customer", "range": "Order"},
    ]
    monkeypatch.setattr(routes, "get_domain", lambda _mgr: domain_session)
    return routes


def test_save_if_then_accepts_attribute_read_on_virtual(ctx, domain_session):
    asyncio.run(ctx.save_if_then_rule(_Request({"rule": READ_RULE, "index": -1}), session_mgr=None))
    assert [r["name"] for r in domain_session.if_then_rules] == ["VipCustomer"]


def test_save_if_then_refuses_write_to_virtual(ctx, domain_session):
    with pytest.raises(ValidationError, match="priority"):
        asyncio.run(ctx.save_if_then_rule(_Request({"rule": WRITE_RULE, "index": -1}), session_mgr=None))
    assert domain_session.if_then_rules == []


def test_save_if_then_accepts_relationship_from_virtual(ctx, domain_session):
    asyncio.run(ctx.save_if_then_rule(_Request({"rule": RELATION_RULE, "index": -1}), session_mgr=None))
    assert "HasOrder" in [r["name"] for r in domain_session.if_then_rules]


def test_if_then_validate_refuses_write_to_virtual(ctx):
    with pytest.raises(ValidationError):
        asyncio.run(ctx.validate_if_then_rule(_Request({"rule": WRITE_RULE}), session_mgr=None))


def test_sparql_validate_refuses_construct_on_virtual(ctx):
    rule = {"name": "S", "enabled": True, "query":
            "CONSTRUCT { ?c :tier \"gold\" } WHERE { ?c a :Customer }"}
    with pytest.raises(ValidationError, match="tier"):
        asyncio.run(ctx.validate_rule("sparql_rules", _Request({"rule": rule}), session_mgr=None))


def test_sparql_validate_accepts_read_of_virtual_attribute(ctx):
    rule = {"name": "S", "enabled": True, "query":
            "CONSTRUCT { ?o :flagged true } WHERE { ?c a :Customer . ?c :loyaltyPoints ?lp . ?o :hasCustomer ?c }"}
    asyncio.run(ctx.validate_rule("sparql_rules", _Request({"rule": rule}), session_mgr=None))


def test_disabled_complex_rule_is_not_checked(ctx):
    rule = {"name": "S", "enabled": False, "query":
            "CONSTRUCT { ?c :tier \"gold\" } WHERE { ?c a :Customer }"}
    assert ctx._virtual_rule_errors("sparql_rules", rule, {"customer"}) == []


# Links the virtual Customer to a local Order through a relationship: allowed,
# the relationship is stored in this context.
LINK_RULE = {
    "name": "LinkOrder",
    "antecedent": "Customer(?x) ^ Order(?z)",
    "consequent": "placedOrder(?x, ?z)",
}


def test_save_if_then_accepts_a_relationship_on_a_virtual_entity(ctx, domain_session):
    asyncio.run(ctx.save_if_then_rule(_Request({"rule": LINK_RULE, "index": -1}), session_mgr=None))
    assert [r["name"] for r in domain_session.if_then_rules] == ["LinkOrder"]


def test_relationship_names_come_from_the_object_properties(ctx, domain_session):
    assert ctx._relationship_names(domain_session) == {"placedorder"}


def test_validate_business_rule_reports_write_to_virtual(ctx):
    errors = ctx._validate_business_rule(
        "if_then_rules", WRITE_RULE, set(), set(), {"customer"}
    )
    assert any("priority" in e for e in errors)


def test_rules_import_rejects_write_to_virtual(ctx, domain_session):
    from back.objects.ontology.RulesPackage import build_package, apply_package

    package = build_package("Ctx", [WRITE_RULE, READ_RULE], [])
    virtual_classes = ctx._virtual_class_names(domain_session)
    result = apply_package(
        package, [], [],
        extra_errors=lambda key, rule: ctx._virtual_rule_errors(key, rule, virtual_classes),
    )
    assert [r["name"] for r in result.rejected] == ["TagCustomer"]
    assert result.added == ["VipCustomer"]
