"""Run-time guard: a business rule never writes to a virtual entity."""

import pytest

from back.core.reasoning.shacl_rules.ShaclFlatSqlBackend import _virtual_guard_filters
from back.core.reasoning.virtual_guard import (
    drop_virtual_rows,
    is_virtual_iri,
    not_virtual_sql,
    relationship_names,
    virtual_prefixes,
)

pytestmark = pytest.mark.unit

BASE = "http://src.org/onto/"
SEG = "Customer"


def _ontology(*classes):
    return {"classes": list(classes)}


def _reference(**extra):
    return {
        "name": "Customer",
        "reference": True,
        "importedFrom": {"domain": "Sales", "instance_base": BASE, "segment": SEG},
        **extra,
    }


class TestVirtualPrefixes:
    def test_reference_class_yields_its_instance_prefix(self):
        assert virtual_prefixes(_ontology(_reference())) == [f"{BASE}{SEG}/"]

    def test_local_excluded_or_incomplete_classes_yield_nothing(self):
        ontology = _ontology(
            {"name": "Order"},
            _reference(excluded=True),
            {"name": "Site", "reference": True, "importedFrom": {"domain": "S"}},
        )
        assert virtual_prefixes(ontology) == []

    def test_empty_ontology(self):
        assert virtual_prefixes(None) == []


class TestIsVirtualIri:
    def test_iri_under_the_prefix_is_virtual(self):
        assert is_virtual_iri(f"{BASE}{SEG}/42", [f"{BASE}{SEG}/"])

    def test_other_iri_and_literal_are_not(self):
        assert not is_virtual_iri(f"{BASE}Order/7", [f"{BASE}{SEG}/"])
        assert not is_virtual_iri("42", [f"{BASE}{SEG}/"])


class TestRelationshipNames:
    def test_only_object_properties_are_relationships(self):
        ontology = {
            "properties": [
                {"name": "Owns", "type": "ObjectProperty"},
                {"name": "owl", "type": "owl:ObjectProperty"},
                {"name": "age", "type": "DatatypeProperty"},
                {"name": "link", "domain": "A", "range": "B"},
            ]
        }
        assert relationship_names(ontology) == {"owns", "owl", "link"}

    def test_missing_ontology_has_none(self):
        assert relationship_names(None) == set()


class TestNotVirtualSql:
    def test_compares_the_exact_prefix_not_a_like_pattern(self):
        sql = not_virtual_sql("u.subject", [f"{BASE}{SEG}/"])
        assert sql == f"NOT (SUBSTRING(u.subject, 1, {len(BASE) + len(SEG) + 1}) = '{BASE}{SEG}/')"

    def test_quotes_are_escaped(self):
        assert "''" in not_virtual_sql("x", ["http://a/o'brien/"])

    def test_no_prefix_is_always_true(self):
        assert not_virtual_sql("x", []) == "1 = 1"


class TestDropVirtualRows:
    def test_dict_rows_touching_a_virtual_entity_are_dropped(self):
        rows = [
            {"subject": f"{BASE}{SEG}/1", "predicate": "p", "object": "v"},
            {"subject": "local/1", "predicate": "p", "object": f"{BASE}{SEG}/2"},
            {"subject": "local/1", "predicate": "p", "object": "v"},
        ]
        assert drop_virtual_rows(rows, [f"{BASE}{SEG}/"]) == [rows[2]]

    def test_object_rows_are_dropped_too(self):
        class Row:
            def __init__(self, subject, obj):
                self.subject, self.object = subject, obj

        rows = [Row("local/1", f"{BASE}{SEG}/2"), Row("local/1", "x")]
        assert [r.object for r in drop_virtual_rows(rows, [f"{BASE}{SEG}/"])] == ["x"]

    def test_relationship_rows_are_kept_even_on_a_virtual_entity(self):
        rows = [
            {"subject": f"{BASE}{SEG}/1", "predicate": "http://t.org/onto/owns", "object": "acc/1"},
            {"subject": f"{BASE}{SEG}/1", "predicate": "http://t.org/onto/tier", "object": "v"},
        ]
        assert drop_virtual_rows(rows, [f"{BASE}{SEG}/"], {"owns"}) == [rows[0]]

    def test_without_prefix_rows_are_kept(self):
        rows = [{"subject": "a", "object": "b"}]
        assert drop_virtual_rows(rows, []) == rows


class TestConsequentGuardFilters:
    def test_every_bound_consequent_variable_is_guarded(self):
        cons = [{"name": "tier", "arity": 2, "args": ["?c", '"gold"']}]
        bindings = {"?c": ("t", "subject")}
        params = {"virtual_prefixes": [f"{BASE}{SEG}/"]}
        filters = _virtual_guard_filters(cons, bindings, lambda v: f"t.{v[1:]}", params)
        assert filters == [not_virtual_sql("t.c", [f"{BASE}{SEG}/"])]

    def test_relationship_atoms_are_not_guarded(self):
        cons = [
            {"name": "owns", "arity": 2, "args": ["?c", "?a"]},
            {"name": "tier", "arity": 2, "args": ["?c", '"gold"']},
        ]
        bindings = {"?c": ("t", "subject"), "?a": ("t", "object")}
        params = {"virtual_prefixes": [f"{BASE}{SEG}/"], "relationship_names": {"owns"}}
        filters = _virtual_guard_filters(cons, bindings, lambda v: f"t.{v[1:]}", params)
        assert filters == [not_virtual_sql("t.c", [f"{BASE}{SEG}/"])]

    def test_a_relationship_only_consequent_adds_no_filter(self):
        cons = [{"name": "owns", "arity": 2, "args": ["?c", "?a"]}]
        bindings = {"?c": ("t", "subject"), "?a": ("t", "object")}
        params = {"virtual_prefixes": [f"{BASE}{SEG}/"], "relationship_names": {"owns"}}
        assert _virtual_guard_filters(cons, bindings, lambda v: v, params) == []

    def test_unbound_variables_and_literals_are_not_guarded(self):
        cons = [{"name": "tier", "arity": 2, "args": ["?c", '"gold"']}]
        params = {"virtual_prefixes": [f"{BASE}{SEG}/"]}
        assert _virtual_guard_filters(cons, {}, lambda v: v, params) == []

    def test_no_prefix_adds_no_filter(self):
        cons = [{"name": "tier", "arity": 1, "args": ["?c"]}]
        assert _virtual_guard_filters(cons, {"?c": ("t", "subject")}, lambda v: v, {}) == []
