"""Business rules may read a virtual entity's attributes, never write to it.

A virtual entity is mapped in another context. Its attributes are read by the
rules (a condition on them is fine), but a rule must never assert or retract
anything about it: no membership, attribute, relationship or retraction, as
subject or as object. The checks here cover the written part only (IF-THEN
THEN part, SPARQL CONSTRUCT / DELETE template).
"""

import pytest

from back.objects.ontology.Rules import Rules

PFX = "PREFIX : <http://ex.org/onto#>\n"

VIRTUAL = {"customer"}


def _errors_if_then(antecedent, consequent="Flagged(?o)"):
    rule = {"name": "R", "antecedent": antecedent, "consequent": consequent}
    return Rules.virtual_write_errors("if_then_rules", rule, VIRTUAL)


def _errors_sparql(query):
    return Rules.virtual_write_errors(
        "sparql_rules", {"name": "S", "query": PFX + query}, VIRTUAL
    )


class TestIfThenReads:
    def test_attribute_condition_on_virtual_subject_is_allowed(self):
        assert _errors_if_then(
            "Customer(?c) ^ placedOrder(?c, ?o) ^ loyaltyPoints(?c, ?lp) "
            "^ builtin:greaterThanOrEqual(?lp, 1000)",
            consequent="Flagged(?o)",
        ) == []

    def test_relationship_from_virtual_subject_in_antecedent_is_allowed(self):
        assert _errors_if_then("Customer(?c) ^ placedOrder(?c, ?o)", "Flagged(?o)") == []

    def test_virtual_object_read_in_antecedent_is_allowed(self):
        assert _errors_if_then("Order(?o) ^ hasCustomer(?o, ?c) ^ tier(?c, ?t)", "Flagged(?o)") == []

    def test_attribute_on_local_class_is_allowed(self):
        assert _errors_if_then("Order(?o) ^ amount(?o, ?a) ^ builtin:greaterThan(?a, 10)") == []


class TestIfThenWrites:
    def test_set_attribute_on_virtual_subject_is_refused(self):
        errors = _errors_if_then("Customer(?c)", consequent='priority(?c, "high")')
        assert len(errors) == 1
        assert "priority" in errors[0] and "Customer" in errors[0]

    def test_membership_of_virtual_class_in_consequent_is_refused(self):
        errors = _errors_if_then("Order(?o)", consequent="Customer(?o)")
        assert errors and "Customer" in errors[0]

    def test_relationship_from_virtual_subject_in_consequent_is_refused(self):
        errors = _errors_if_then("Customer(?c) ^ Order(?o)", consequent="placedOrder(?c, ?o)")
        assert errors and "placedOrder" in errors[0]

    def test_relationship_to_virtual_object_in_consequent_is_refused(self):
        errors = _errors_if_then("Customer(?c) ^ Order(?o)", consequent="placedOrder(?o, ?c)")
        assert errors and "Customer" in errors[0]

    def test_retraction_on_virtual_entity_is_refused(self):
        rule = {
            "name": "R",
            "action": "retract",
            "antecedent": "Customer(?c) ^ loyaltyPoints(?c, ?lp)",
            "consequent": "loyaltyPoints(?c, ?lp)",
        }
        errors = Rules.virtual_write_errors("if_then_rules", rule, VIRTUAL)
        assert errors and "loyaltyPoints" in errors[0]

    def test_write_on_untyped_variable_is_not_checked_here(self):
        # ?x has no explicit virtual class: the runtime guard covers it.
        assert _errors_if_then("Order(?x)", consequent="Flagged(?x)") == []


class TestComplexRuleReads:
    def test_data_predicate_on_typed_virtual_subject_in_where_is_allowed(self):
        assert _errors_sparql(
            "CONSTRUCT { ?o :flagged true } WHERE { ?c a :Customer . ?c :loyaltyPoints ?lp . ?o :hasCustomer ?c }"
        ) == []


class TestComplexRuleWrites:
    def test_set_attribute_in_construct_head_on_virtual_is_refused(self):
        errors = _errors_sparql('CONSTRUCT { ?c :tier "gold" } WHERE { ?c a :Customer }')
        assert errors and "tier" in errors[0]

    def test_membership_of_virtual_class_in_construct_head_is_refused(self):
        errors = _errors_sparql("CONSTRUCT { ?o a :Customer } WHERE { ?o a :Order }")
        assert errors and "Customer" in errors[0]

    def test_relationship_to_virtual_object_in_construct_head_is_refused(self):
        errors = _errors_sparql(
            "CONSTRUCT { ?o :hasCustomer ?c } WHERE { ?c a :Customer . ?o a :Order }"
        )
        assert errors and "Customer" in errors[0]

    def test_removal_of_attribute_on_virtual_is_refused(self):
        errors = _errors_sparql(
            "DELETE { ?c :loyaltyPoints ?lp } WHERE { ?c a :Customer . ?c :loyaltyPoints ?lp }"
        )
        assert errors and "loyaltyPoints" in errors[0]

    def test_untyped_subject_is_not_checked_here(self):
        assert _errors_sparql("CONSTRUCT { ?c :flagged true } WHERE { ?c :loyaltyPoints ?lp }") == []


class TestVirtualClassNames:
    def test_reference_classes_are_virtual_and_lowercased(self):
        classes = [{"name": "Customer", "reference": True}, {"name": "Order"}]
        assert Rules.virtual_class_names(classes) == {"customer"}

    def test_unrelated_key_is_ignored(self):
        assert Rules.virtual_write_errors("other", {}, VIRTUAL) == []


@pytest.mark.parametrize("key", ["if_then_rules", "sparql_rules"])
def test_rule_with_no_virtual_class_has_no_errors(key):
    rule = {
        "name": "R",
        "antecedent": "Order(?o) ^ amount(?o, ?a)",
        "consequent": "Flagged(?o)",
        "query": PFX + "CONSTRUCT { ?o a :Flagged } WHERE { ?o a :Order . ?o :amount ?a }",
    }
    assert Rules.virtual_write_errors(key, rule, set()) == []
