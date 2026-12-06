"""Business rules may read a virtual entity's attributes, never write its type or attributes.

A virtual entity is mapped in another context. Its attributes are read by the
rules (a condition on them is fine), but a rule must never assert or retract
its membership or an attribute. A relationship is stored in this context, so a
rule may link or unlink a virtual entity. The checks here cover the written part
only (IF-THEN THEN part, SPARQL CONSTRUCT / DELETE template).
"""

import pytest

from back.objects.ontology.Rules import Rules

PFX = "PREFIX : <http://ex.org/onto#>\n"

VIRTUAL = {"customer"}


RELATIONSHIPS = {"owns", "placedorder"}


def _errors_if_then(antecedent, consequent="Flagged(?o)", relationships=()):
    rule = {"name": "R", "antecedent": antecedent, "consequent": consequent}
    return Rules.virtual_write_errors("if_then_rules", rule, VIRTUAL, relationships)


def _errors_sparql(query, relationships=()):
    return Rules.virtual_write_errors(
        "sparql_rules", {"name": "S", "query": PFX + query}, VIRTUAL, relationships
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

    def test_unknown_property_on_virtual_subject_is_refused_as_an_attribute(self):
        errors = _errors_if_then("Customer(?c) ^ Order(?o)", consequent="placedOrder(?c, ?o)")
        assert errors and "placedOrder" in errors[0]


class TestRelationshipsAreLocal:
    def test_relationship_from_virtual_subject_is_allowed(self):
        assert _errors_if_then(
            "Customer(?x) ^ Account(?z)", consequent="owns(?x, ?z)", relationships=RELATIONSHIPS
        ) == []

    def test_relationship_to_virtual_object_is_allowed(self):
        assert _errors_if_then(
            "Account(?z) ^ Customer(?x)", consequent="owns(?x, ?z)", relationships=RELATIONSHIPS
        ) == []

    def test_relationship_name_is_matched_case_insensitively(self):
        assert _errors_if_then(
            "Customer(?x) ^ Order(?o)", consequent="placedOrder(?x, ?o)", relationships=RELATIONSHIPS
        ) == []

    def test_attribute_is_still_refused_next_to_a_relationship(self):
        errors = _errors_if_then(
            "Customer(?x) ^ Account(?z)",
            consequent='owns(?x, ?z) ^ priority(?x, "high")',
            relationships=RELATIONSHIPS,
        )
        assert len(errors) == 1 and "priority" in errors[0]

    def test_membership_is_still_refused_with_relationships_known(self):
        errors = _errors_if_then("Order(?o)", consequent="Customer(?o)", relationships=RELATIONSHIPS)
        assert errors and "Customer" in errors[0]

    def test_sparql_construct_of_a_relationship_is_allowed(self):
        query = (
            "CONSTRUCT { ?c :owns ?a } WHERE { ?c a :Customer . ?a a :Account }"
        )
        assert _errors_sparql(query, RELATIONSHIPS) == []
        assert _errors_sparql(query) != []

    def test_sparql_construct_of_an_attribute_is_still_refused(self):
        query = 'CONSTRUCT { ?c :tier "gold" } WHERE { ?c a :Customer }'
        assert _errors_sparql(query, RELATIONSHIPS) != []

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
