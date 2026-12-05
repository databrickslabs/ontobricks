"""Attribute use on a virtual entity is refused in IF-THEN and Complex rules.

A virtual entity is mapped in another context: its attributes are not stored
here, so an attribute condition, a set-attribute action or a Complex data
predicate on it could never match. Relationships to a virtual entity stay valid.
"""

import pytest

from back.objects.ontology.Rules import Rules

PFX = "PREFIX : <http://ex.org/onto#>\n"

VIRTUAL = {"customer"}
RELATIONS = {"placedorder", "livesat"}


def _if_then(antecedent, consequent="Flagged(?c)"):
    return {"name": "R", "antecedent": antecedent, "consequent": consequent}


def _errors_if_then(antecedent, consequent="Flagged(?c)"):
    return Rules.virtual_attribute_errors(
        "if_then_rules", _if_then(antecedent, consequent), VIRTUAL, RELATIONS
    )


def _errors_sparql(query):
    return Rules.virtual_attribute_errors(
        "sparql_rules", {"name": "S", "query": PFX + query}, VIRTUAL, RELATIONS
    )


class TestIfThenAttributes:
    def test_attribute_condition_on_virtual_subject_is_refused(self):
        errors = _errors_if_then(
            "Customer(?c) ^ loyaltyPoints(?c, ?lp) ^ builtin:greaterThanOrEqual(?lp, 1000)"
        )
        assert len(errors) == 1
        assert "loyaltyPoints" in errors[0] and "Customer" in errors[0]

    def test_set_attribute_action_on_virtual_subject_is_refused(self):
        errors = _errors_if_then(
            "Customer(?c)", consequent='priority(?c, "high")'
        )
        assert len(errors) == 1
        assert "priority" in errors[0]

    def test_relationship_from_virtual_subject_is_allowed(self):
        assert _errors_if_then("Customer(?c) ^ placedOrder(?c, ?o)", "Flagged(?c)") == []

    def test_class_membership_of_virtual_entity_is_allowed(self):
        assert _errors_if_then("Customer(?c)") == []

    def test_attribute_on_local_class_is_allowed(self):
        errors = _errors_if_then(
            "Order(?o) ^ amount(?o, ?a) ^ builtin:greaterThan(?a, 10)",
            consequent="Flagged(?o)",
        )
        assert errors == []

    def test_builtin_atoms_are_not_attributes(self):
        assert _errors_if_then(
            "Customer(?c) ^ builtin:greaterThan(?c, 1)", consequent="Flagged(?c)"
        ) == []

    def test_variable_not_typed_by_virtual_class_is_not_checked(self):
        # ?x is untyped here: only explicitly typed variables are checked.
        assert _errors_if_then("Order(?x) ^ amount(?x, ?a)", consequent="Flagged(?x)") == []

    def test_attribute_on_virtual_in_consequent_is_refused(self):
        errors = _errors_if_then("Customer(?c) ^ Other(?c)", consequent='Customer(?c) ^ tier(?c, "gold")')
        assert any("tier" in e for e in errors)


class TestComplexRuleAttributes:
    def test_data_predicate_on_typed_virtual_subject_is_refused(self):
        errors = _errors_sparql(
            "CONSTRUCT { ?c :flagged true } WHERE { ?c a :Customer . ?c :loyaltyPoints ?lp }"
        )
        assert len(errors) == 1
        assert "loyaltyPoints" in errors[0]

    def test_set_attribute_in_construct_head_is_refused(self):
        errors = _errors_sparql(
            'CONSTRUCT { ?c :tier "gold" } WHERE { ?c a :Customer }'
        )
        assert any("tier" in e for e in errors)

    def test_relationship_from_typed_virtual_subject_is_allowed(self):
        errors = _errors_sparql(
            "CONSTRUCT { ?c :livesAt ?a } WHERE { ?c a :Customer . ?c :placedOrder ?o . ?o :livesAt ?a }"
        )
        assert errors == []

    def test_removal_rule_with_attribute_on_virtual_is_refused(self):
        errors = _errors_sparql(
            "DELETE { ?c :loyaltyPoints ?lp } WHERE { ?c a :Customer . ?c :loyaltyPoints ?lp }"
        )
        assert errors and all("loyaltyPoints" in e for e in errors)

    def test_untyped_subject_is_not_checked(self):
        assert _errors_sparql("CONSTRUCT { ?c :flagged true } WHERE { ?c :loyaltyPoints ?lp }") == []

    def test_unrelated_key_is_ignored(self):
        assert Rules.virtual_attribute_errors("other", {}, VIRTUAL, RELATIONS) == []


class TestVirtualNameSets:
    def test_reference_classes_are_virtual_and_lowercased(self):
        classes = [
            {"name": "Customer", "reference": True},
            {"name": "Order"},
        ]
        virtual, _ = Rules.virtual_name_sets(classes, [])
        assert virtual == {"customer"}

    def test_object_properties_are_relations_datatype_properties_are_not(self):
        properties = [
            {"name": "placedOrder", "type": "ObjectProperty", "domain": "Customer", "range": "Order"},
            {"name": "amount", "type": "DatatypeProperty", "domain": "Order", "range": "decimal"},
        ]
        _, relations = Rules.virtual_name_sets([], properties)
        assert relations == {"placedorder"}


@pytest.mark.parametrize("key", ["if_then_rules", "sparql_rules"])
def test_rule_with_no_virtual_class_has_no_errors(key):
    rule = {"name": "R", "antecedent": "Order(?o) ^ amount(?o, ?a)",
            "consequent": "Flagged(?o)", "query": PFX + "CONSTRUCT { ?o a :Flagged } WHERE { ?o a :Order . ?o :amount ?a }"}
    assert Rules.virtual_attribute_errors(key, rule, set(), set()) == []
