"""Routes refuse attribute use on a virtual entity, whatever the write path."""

import asyncio

import pytest

from back.core.errors import ValidationError

pytestmark = pytest.mark.unit

ATTRIBUTE_RULE = {
    "name": "VipCustomer",
    "antecedent": "Customer(?c) ^ loyaltyPoints(?c, ?lp) ^ builtin:greaterThanOrEqual(?lp, 1000)",
    "consequent": "Vip(?c)",
}
RELATION_RULE = {
    "name": "HasOrder",
    "antecedent": "Customer(?c) ^ placedOrder(?c, ?o)",
    "consequent": "Vip(?c)",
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


def test_save_if_then_refuses_attribute_condition_on_virtual(ctx, domain_session):
    req = _Request({"rule": ATTRIBUTE_RULE, "index": -1})
    with pytest.raises(ValidationError, match="loyaltyPoints"):
        asyncio.run(ctx.save_if_then_rule(req, session_mgr=None))
    assert domain_session.if_then_rules == []


def test_save_if_then_accepts_relationship_from_virtual(ctx, domain_session):
    req = _Request({"rule": RELATION_RULE, "index": -1})
    asyncio.run(ctx.save_if_then_rule(req, session_mgr=None))
    assert [r["name"] for r in domain_session.if_then_rules] == ["HasOrder"]


def test_if_then_validate_refuses_attribute_on_virtual(ctx):
    req = _Request({"rule": ATTRIBUTE_RULE})
    with pytest.raises(ValidationError):
        asyncio.run(ctx.validate_if_then_rule(req, session_mgr=None))


def test_sparql_validate_refuses_attribute_on_virtual(ctx):
    rule = {"name": "S", "enabled": True, "query":
            "CONSTRUCT { ?c :flagged true } WHERE { ?c a :Customer . ?c :loyaltyPoints ?lp }"}
    with pytest.raises(ValidationError, match="loyaltyPoints"):
        asyncio.run(ctx.validate_rule("sparql_rules", _Request({"rule": rule}), session_mgr=None))


def test_disabled_complex_rule_is_not_checked(ctx):
    rule = {"name": "S", "enabled": False, "query":
            "CONSTRUCT { ?c :flagged true } WHERE { ?c a :Customer . ?c :loyaltyPoints ?lp }"}
    assert ctx._virtual_rule_errors("sparql_rules", rule, (set(), set())) == []


def test_validate_business_rule_reports_virtual_attribute(ctx):
    virtual, relations = ({"customer"}, {"placedorder"})
    errors = ctx._validate_business_rule(
        "if_then_rules", ATTRIBUTE_RULE, set(), set(), (virtual, relations)
    )
    assert any("loyaltyPoints" in e for e in errors)


def test_rules_import_rejects_attribute_on_virtual(ctx, domain_session):
    from back.objects.ontology.RulesPackage import build_package, apply_package

    package = build_package("Ctx", [ATTRIBUTE_RULE, RELATION_RULE], [])
    virtual_sets = ctx._virtual_name_sets(domain_session)
    result = apply_package(
        package, [], [],
        extra_errors=lambda key, rule: ctx._virtual_rule_errors(key, rule, virtual_sets),
    )
    assert [r["name"] for r in result.rejected] == ["VipCustomer"]
    assert result.added == ["HasOrder"]
