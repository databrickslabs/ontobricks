"""Tests for the ReasoningService orchestration layer.

Complements test_reasoning.py (models + OWLRL) and test_if_then_engine.py
(IF-THEN translators + engine) by covering the service-level orchestration,
phase skipping, graph reasoning, constraint checks, and helper functions.
"""

import importlib

import pytest
from unittest.mock import MagicMock, PropertyMock, patch

from back.core.reasoning.results.InferredTriple import InferredTriple
from back.core.reasoning.results.ReasoningResult import ReasoningResult
from back.core.reasoning.results.RuleViolation import RuleViolation
from back.core.reasoning.ReasoningService import (
    OVERRIDES_OPTIMIZE_MIN_TRIPLES,
    ReasoningService,
)

_local_name = ReasoningService._local_name
_namespace_parts = ReasoningService._namespace_parts

_has_owlrl = importlib.util.find_spec("owlrl") is not None
requires_owlrl = pytest.mark.skipif(not _has_owlrl, reason="owlrl not installed")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _domain_session(
    ontology=None,
    owl_content="",
    if_then_rules=None,
    info=None,
):
    """Build a lightweight mock DomainSession."""
    domain = MagicMock()
    domain.ontology = ontology or {
        "name": "TestOntology",
        "base_uri": "http://test.org/ontology#",
        "classes": [
            {"uri": "http://test.org/ontology#Customer", "name": "Customer"},
            {"uri": "http://test.org/ontology#Order", "name": "Order"},
        ],
        "properties": [
            {
                "uri": "http://test.org/ontology#hasOrder",
                "name": "hasOrder",
                "characteristics": [],
            },
        ],
        "constraints": [],
        "if_then_rules": if_then_rules or [],
        "shacl_shapes": [],
    }
    domain.generated_owl = owl_content
    domain.if_then_rules = if_then_rules or []
    domain.info = info or {"name": "test_graph"}
    return domain


# ===========================================================================
# Utility function tests
# ===========================================================================


class TestLocalName:
    def test_fragment(self):
        assert _local_name("http://example.org/ontology#Customer") == "Customer"

    def test_path(self):
        assert _local_name("http://example.org/ontology/Customer") == "Customer"

    def test_no_separator(self):
        assert _local_name("Customer") == "Customer"


class TestNamespaceParts:
    def test_hash_ending(self):
        data_ns, sep = _namespace_parts("http://example.org/ontology#")
        assert sep == ""
        assert data_ns == "http://example.org/ontology/"

    def test_slash_ending(self):
        data_ns, sep = _namespace_parts("http://example.org/ontology/")
        assert sep == ""
        assert data_ns == "http://example.org/ontology/"

    def test_no_ending(self):
        data_ns, sep = _namespace_parts("http://example.org/ontology")
        assert sep == "#"
        assert data_ns == "http://example.org/ontology/"

    def test_empty(self):
        data_ns, sep = _namespace_parts("")
        assert sep == "#"
        assert data_ns == ""


# ===========================================================================
# Normalize property URI
# ===========================================================================


class TestNormalizePropertyUri:
    def test_empty_uri_uses_name(self):
        uri = ReasoningService._normalize_property_uri(
            "", "http://ex.org/data/", "http://ex.org#", "#", "myProp"
        )
        assert uri == "http://ex.org/data/myProp"

    def test_uri_not_in_data_ns_gets_rewritten(self):
        uri = ReasoningService._normalize_property_uri(
            "http://other.org/myProp",
            "http://ex.org/data/",
            "http://ex.org#",
            "#",
            "myProp",
        )
        assert uri == "http://ex.org/data/myProp"

    def test_uri_already_in_data_ns_unchanged(self):
        uri = ReasoningService._normalize_property_uri(
            "http://ex.org/data/myProp",
            "http://ex.org/data/",
            "http://ex.org#",
            "#",
            "myProp",
        )
        assert uri == "http://ex.org/data/myProp"


# ===========================================================================
# Find properties by characteristic
# ===========================================================================


class TestFindPropertiesByCharacteristic:
    def test_finds_transitive(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "properties": [
                {
                    "name": "isPartOf",
                    "uri": "http://ex.org#isPartOf",
                    "characteristics": ["transitive"],
                },
                {
                    "name": "hasOrder",
                    "uri": "http://ex.org#hasOrder",
                    "characteristics": [],
                },
            ],
        }
        result = ReasoningService._find_properties_by_characteristic(
            ontology, "transitive"
        )
        assert len(result) == 1
        assert "isPartOf" in result[0]

    def test_finds_symmetric(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "properties": [
                {
                    "name": "hasSibling",
                    "uri": "http://ex.org#hasSibling",
                    "characteristics": ["Symmetric"],
                },
            ],
        }
        result = ReasoningService._find_properties_by_characteristic(
            ontology, "symmetric"
        )
        assert len(result) == 1

    def test_no_matching_characteristic(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "properties": [
                {
                    "name": "hasOrder",
                    "uri": "http://ex.org#hasOrder",
                    "characteristics": [],
                },
            ],
        }
        result = ReasoningService._find_properties_by_characteristic(
            ontology, "transitive"
        )
        assert len(result) == 0


class TestAxiomDerivedReasoning:
    """Axioms (Expr. & Axioms) drive graph reasoning — the modern path, not the
    legacy property-characteristics panel. See databrickslabs/ontobricks#237."""

    def test_self_property_chain_is_transitive(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {
                    "type": "propertyChain",
                    "subject": "http://ex.org#isPartOf",
                    "chain": ["http://ex.org#isPartOf", "http://ex.org#isPartOf"],
                }
            ],
        }
        result = ReasoningService._find_transitive_from_axioms(ontology)
        assert len(result) == 1
        assert "isPartOf" in result[0]

    def test_mixed_chain_is_not_transitive(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {
                    "type": "propertyChain",
                    "subject": "http://ex.org#locatedIn",
                    "chain": ["http://ex.org#locatedIn", "http://ex.org#partOf"],
                }
            ],
        }
        assert ReasoningService._find_transitive_from_axioms(ontology) == []

    def test_three_element_self_chain_is_not_transitive(self):
        # p . p . p => p does NOT imply transitivity (only p . p => p does).
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {
                    "type": "propertyChain",
                    "subject": "http://ex.org#isPartOf",
                    "chain": ["http://ex.org#isPartOf"] * 3,
                }
            ],
        }
        assert ReasoningService._find_transitive_from_axioms(ontology) == []

    def test_imported_axiom_shape_with_result_property(self):
        # OntologyParser emits ``resultProperty`` + local-name chain members.
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {
                    "type": "propertyChain",
                    "resultProperty": "isPartOf",
                    "chain": ["isPartOf", "isPartOf"],
                }
            ],
        }
        result = ReasoningService._find_transitive_from_axioms(ontology)
        assert result == ["http://ex.org/isPartOf"]

    def test_missing_axioms_key_or_result_property(self):
        assert ReasoningService._find_transitive_from_axioms({"base_uri": "x#"}) == []
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {"type": "propertyChain", "chain": ["isPartOf", "isPartOf"]},
                {"type": "propertyChain", "subject": "isPartOf", "chain": None},
            ],
        }
        assert ReasoningService._find_transitive_from_axioms(ontology) == []

    def test_inverse_of_axiom_yields_both_directions(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {
                    "type": "inverseOf",
                    "subject": "http://ex.org#locatedInRegion",
                    "objects": ["http://ex.org#hasWinery"],
                }
            ],
        }
        pairs = ReasoningService._find_inverse_pairs_from_axioms(ontology)
        assert len(pairs) == 2

        def _local(uri: str) -> str:
            return uri.replace("#", "/").rsplit("/", 1)[-1]

        resolved = {(_local(p), _local(q)) for p, q in pairs}
        assert resolved == {
            ("locatedInRegion", "hasWinery"),
            ("hasWinery", "locatedInRegion"),
        }

    @pytest.mark.parametrize(
        "ref",
        ["hasWinery", "ex#hasWinery", "a/b/hasWinery", " hasWinery ", "http://other.org/v#hasWinery"],
    )
    def test_axiom_refs_resolve_to_data_namespace_predicate(self, ref):
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {
                    "type": "inverseOf",
                    "subject": "locatedInRegion",
                    "objects": [ref],
                }
            ],
        }
        pairs = ReasoningService._find_inverse_pairs_from_axioms(ontology)
        assert pairs == [
            ("http://ex.org/locatedInRegion", "http://ex.org/hasWinery"),
            ("http://ex.org/hasWinery", "http://ex.org/locatedInRegion"),
        ]

    def test_duplicate_and_mirrored_inverse_axioms_are_deduplicated(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {"type": "inverseOf", "subject": "p", "objects": ["q"]},
                {"type": "inverseOf", "subject": "q", "objects": ["p"]},
                {"type": "inverseOf", "subject": "p", "objects": ["q"]},
            ],
        }
        assert len(ReasoningService._find_inverse_pairs_from_axioms(ontology)) == 2

    def test_inverse_of_self_is_ignored(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "axioms": [
                {
                    "type": "inverseOf",
                    "subject": "http://ex.org#knows",
                    "objects": ["http://ex.org#knows"],
                }
            ],
        }
        assert ReasoningService._find_inverse_pairs_from_axioms(ontology) == []


# ===========================================================================
# run_full_reasoning — phase orchestration
# ===========================================================================


class TestRunFullReasoning:
    def test_all_phases_disabled(self):
        svc = ReasoningService(_domain_session())
        result = svc.run_full_reasoning({"tbox": False, "if_then": False, "graph": False})
        assert result.stats.get("tbox_skipped") is True
        assert result.stats.get("if_then_skipped") is True
        assert result.stats.get("graph_skipped") is True
        assert "total_duration_seconds" in result.stats

    def test_tbox_skipped_when_no_owl(self):
        svc = ReasoningService(_domain_session(owl_content=""))
        result = svc.run_full_reasoning({"if_then": False, "graph": False})
        assert result.stats.get("tbox_skipped") is True

    def test_if_then_skipped_when_no_rules(self):
        svc = ReasoningService(_domain_session(if_then_rules=[]))
        result = svc.run_full_reasoning({"tbox": False, "graph": False})
        assert result.stats.get("if_then_skipped") is True

    def test_if_then_uses_ontology_rules_when_attr_empty(self):
        domain = _domain_session(if_then_rules=[])
        domain.if_then_rules = []
        domain.ontology["if_then_rules"] = [
            {
                "name": "keep",
                "antecedent": "Customer(?x) \u2227 hasOrder(?x, ?y)",
                "consequent": "hasOrder(?x, ?y)",
            }
        ]
        store = MagicMock()
        store.execute_query.return_value = []
        result = ReasoningService(domain, store).run_if_then_rules()
        assert result.stats.get("skipped") is not True
        assert result.stats.get("rules_count") == 1

    def test_graph_skipped_when_no_store(self):
        svc = ReasoningService(_domain_session(), triplestore_backend=None)
        result = svc.run_full_reasoning({"tbox": False, "if_then": False})
        assert result.stats.get("graph_skipped") is True

    @requires_owlrl
    def test_tbox_phase_runs(self):
        owl = (
            "@prefix owl: <http://www.w3.org/2002/07/owl#> .\n"
            "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n"
            "@prefix ex: <http://test.org/ontology#> .\n"
            "ex:A a owl:Class .\n"
            "ex:B a owl:Class ; rdfs:subClassOf ex:A .\n"
        )
        svc = ReasoningService(_domain_session(owl_content=owl))
        result = svc.run_full_reasoning({"if_then": False, "graph": False})
        assert "tbox_duration_seconds" in result.stats
        assert result.stats.get("tbox_skipped") is not True

    def test_phase_error_captured_in_stats(self):
        domain = _domain_session()
        domain.generated_owl = "invalid turtle!!!"
        svc = ReasoningService(domain)
        result = svc.run_full_reasoning({"if_then": False, "graph": False})
        has_error = result.stats.get("tbox_error") or result.stats.get("tbox_skipped")
        assert has_error


# ===========================================================================
# run_tbox_reasoning
# ===========================================================================


class TestRunTboxReasoning:
    def test_no_owl_content(self):
        svc = ReasoningService(_domain_session(owl_content=""))
        result = svc.run_tbox_reasoning()
        assert result.stats.get("skipped") is True

    @requires_owlrl
    def test_with_valid_owl(self):
        owl = (
            "@prefix owl: <http://www.w3.org/2002/07/owl#> .\n"
            "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n"
            "@prefix ex: <http://test.org/ontology#> .\n"
            "ex:Animal a owl:Class .\n"
            "ex:Dog a owl:Class ; rdfs:subClassOf ex:Animal .\n"
        )
        svc = ReasoningService(_domain_session(owl_content=owl))
        result = svc.run_tbox_reasoning()
        assert result.stats["phase"] == "tbox"
        assert result.stats["original_count"] > 0


# ===========================================================================
# run_if_then_rules
# ===========================================================================


class TestRunIfThenRules:
    def test_no_rules(self):
        svc = ReasoningService(_domain_session(if_then_rules=[]))
        result = svc.run_if_then_rules()
        assert result.stats.get("skipped") is True

    def test_no_store(self):
        rules = [{"name": "r1", "antecedent": "A(?x)", "consequent": "B(?x)"}]
        svc = ReasoningService(
            _domain_session(if_then_rules=rules), triplestore_backend=None
        )
        result = svc.run_if_then_rules()
        assert result.stats.get("skipped") is True

    def test_with_rules_and_store(self):
        rules = [
            {
                "name": "test_rule",
                "antecedent": "Customer(?x) \u2227 hasOrder(?x, ?y)",
                "consequent": "hasOrder(?x, ?z)",
            }
        ]
        store = MagicMock()
        store.execute_query.return_value = [{"s": "http://test.org/data/c1"}]
        svc = ReasoningService(
            _domain_session(if_then_rules=rules),
            triplestore_backend=store,
        )
        result = svc.run_if_then_rules()
        assert result.stats["phase"] == "if_then"


# ===========================================================================
# run_graph_reasoning
# ===========================================================================


class TestRunGraphReasoning:
    def test_no_store(self):
        svc = ReasoningService(_domain_session(), triplestore_backend=None)
        result = svc.run_graph_reasoning()
        assert result.stats.get("skipped") is True

    def test_transitive_closure(self):
        store = MagicMock()
        store.transitive_closure.return_value = [
            {
                "subject": "http://ex.org/a",
                "predicate": "http://ex.org/isPartOf",
                "object": "http://ex.org/c",
            },
        ]
        store.symmetric_expand.return_value = []

        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [
                {
                    "name": "isPartOf",
                    "uri": "http://ex.org#isPartOf",
                    "characteristics": ["transitive"],
                },
            ],
            "constraints": [],
            "if_then_rules": [],
            "shacl_shapes": [],
        }
        svc = ReasoningService(
            _domain_session(ontology=ontology),
            triplestore_backend=store,
        )
        result = svc.run_graph_reasoning()
        assert result.stats["phase"] == "graph"
        assert len(result.inferred_triples) == 1
        assert result.inferred_triples[0].provenance == "graph:transitive"

    def test_symmetric_expand(self):
        store = MagicMock()
        store.transitive_closure.return_value = []
        store.symmetric_expand.return_value = [
            {
                "subject": "http://ex.org/b",
                "predicate": "http://ex.org/hasSibling",
                "object": "http://ex.org/a",
            },
        ]

        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [
                {
                    "name": "hasSibling",
                    "uri": "http://ex.org#hasSibling",
                    "characteristics": ["symmetric"],
                },
            ],
            "constraints": [],
            "if_then_rules": [],
            "shacl_shapes": [],
        }
        svc = ReasoningService(
            _domain_session(ontology=ontology),
            triplestore_backend=store,
        )
        result = svc.run_graph_reasoning()
        assert len(result.inferred_triples) == 1
        assert result.inferred_triples[0].provenance == "graph:symmetric"

    def test_transitive_from_self_property_chain_axiom(self):
        store = MagicMock()
        store.transitive_closure.return_value = [
            {
                "subject": "http://ex.org/a",
                "predicate": "http://ex.org/isPartOf",
                "object": "http://ex.org/c",
            },
        ]
        store.symmetric_expand.return_value = []
        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [],
            "axioms": [
                {
                    "type": "propertyChain",
                    "subject": "http://ex.org#isPartOf",
                    "chain": ["http://ex.org#isPartOf", "http://ex.org#isPartOf"],
                }
            ],
            "constraints": [],
            "swrl_rules": [],
            "shacl_shapes": [],
        }
        svc = ReasoningService(
            _domain_session(ontology=ontology), triplestore_backend=store
        )
        result = svc.run_graph_reasoning()
        store.transitive_closure.assert_called_once()
        assert len(result.inferred_triples) == 1
        assert result.inferred_triples[0].provenance == "graph:transitive"

    def test_inverse_expand_from_inverse_of_axiom(self):
        store = MagicMock()
        store.transitive_closure.return_value = []
        store.symmetric_expand.return_value = []
        store.inverse_expand.return_value = [
            {
                "subject": "http://ex.org/winery",
                "predicate": "http://ex.org/hasWinery",
                "object": "http://ex.org/region",
            },
        ]
        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [],
            "axioms": [
                {
                    "type": "inverseOf",
                    "subject": "http://ex.org#locatedInRegion",
                    "objects": ["http://ex.org#hasWinery"],
                }
            ],
            "constraints": [],
            "swrl_rules": [],
            "shacl_shapes": [],
        }
        svc = ReasoningService(
            _domain_session(ontology=ontology), triplestore_backend=store
        )
        result = svc.run_graph_reasoning()
        # Both directions of the symmetric owl:inverseOf pair are expanded.
        assert store.inverse_expand.call_count == 2
        assert all(
            t.provenance == "graph:inverse" for t in result.inferred_triples
        )
        assert len(result.inferred_triples) == 2

    def test_inverse_expand_failure_does_not_abort_other_ops(self):
        store = MagicMock()
        store.transitive_closure.return_value = [
            {
                "subject": "http://ex.org/a",
                "predicate": "http://ex.org/isPartOf",
                "object": "http://ex.org/c",
            },
        ]
        store.symmetric_expand.return_value = []
        store.inverse_expand.side_effect = Exception("SQL error")
        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [
                {
                    "name": "isPartOf",
                    "uri": "http://ex.org#isPartOf",
                    "characteristics": ["transitive"],
                },
            ],
            "axioms": [
                {
                    "type": "inverseOf",
                    "subject": "http://ex.org#locatedInRegion",
                    "objects": ["http://ex.org#hasWinery"],
                }
            ],
            "constraints": [],
            "swrl_rules": [],
            "shacl_shapes": [],
        }
        svc = ReasoningService(
            _domain_session(ontology=ontology), triplestore_backend=store
        )
        result = svc.run_graph_reasoning()
        assert store.inverse_expand.call_count == 2
        # The transitive result survives; the failing inverse op adds nothing.
        assert [t.provenance for t in result.inferred_triples] == ["graph:transitive"]

    def test_store_method_failure_handled(self):
        store = MagicMock()
        store.transitive_closure.side_effect = Exception("Cypher error")
        store.symmetric_expand.return_value = []

        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [
                {
                    "name": "isPartOf",
                    "uri": "http://ex.org#isPartOf",
                    "characteristics": ["transitive"],
                },
            ],
            "constraints": [],
            "if_then_rules": [],
            "shacl_shapes": [],
        }
        svc = ReasoningService(
            _domain_session(ontology=ontology),
            triplestore_backend=store,
        )
        result = svc.run_graph_reasoning()
        assert result.stats["phase"] == "graph"
        assert len(result.inferred_triples) == 0


# ===========================================================================
# run_constraint_checks
# ===========================================================================


class TestRunConstraintChecks:
    def test_no_constraints_and_no_shapes(self):
        svc = ReasoningService(_domain_session())
        result = svc.run_constraint_checks()
        assert result.stats.get("skipped") is True

    def test_no_store(self):
        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [],
            "constraints": [
                {
                    "type": "minCardinality",
                    "className": "X",
                    "property": "p",
                    "cardinalityValue": 1,
                }
            ],
            "if_then_rules": [],
            "shacl_shapes": [],
        }
        svc = ReasoningService(
            _domain_session(ontology=ontology), triplestore_backend=None
        )
        result = svc.run_constraint_checks()
        assert result.stats.get("skipped") is True

    def test_constraint_check_skipped_for_sql_backends(self):
        """run_constraint_checks is currently a no-op until a Cypher-capable
        backend is wired in; the SQL-based default skips with a reason."""
        ontology = {
            "base_uri": "http://ex.org#",
            "classes": [],
            "properties": [],
            "constraints": [
                {
                    "type": "minCardinality",
                    "className": "X",
                    "property": "p",
                    "cardinalityValue": 1,
                }
            ],
            "if_then_rules": [],
            "shacl_shapes": [],
        }
        store = MagicMock()  # SQL-backed store
        svc = ReasoningService(
            _domain_session(ontology=ontology), triplestore_backend=store
        )
        result = svc.run_constraint_checks()
        assert result.stats.get("skipped") is True
        assert "Cypher-capable" in result.stats.get("reason", "")


# ===========================================================================
# materialize_inferred
# ===========================================================================


class TestMaterializeInferred:
    def test_no_store(self):
        svc = ReasoningService(_domain_session(), triplestore_backend=None)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple("s1", "p1", "o1", "test"),
            ]
        )
        assert svc.materialize_inferred(result) == 0

    def test_empty_triples(self):
        store = MagicMock()
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult()
        assert svc.materialize_inferred(result) == 0
        store.insert_triples.assert_not_called()

    def test_inserts_triples(self):
        store = MagicMock()
        store.insert_triples.return_value = 2
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
                InferredTriple(
                    "http://ex.org/c", "http://ex.org/p", "http://ex.org/d", "test"
                ),
            ]
        )
        count = svc.materialize_inferred(result)
        assert count == 2
        store.insert_triples.assert_called_once()

    def test_calls_optimize_inferred_companion_after_a_large_insert(self):
        store = MagicMock()
        store.insert_triples.return_value = OVERRIDES_OPTIMIZE_MIN_TRIPLES
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        svc.materialize_inferred(result)
        store.optimize_inferred_companion.assert_called_once_with(
            store.insert_triples.call_args[0][0]
        )

    def test_small_insert_does_not_optimize(self):
        store = MagicMock()
        store.insert_triples.return_value = OVERRIDES_OPTIMIZE_MIN_TRIPLES - 1
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        svc.materialize_inferred(result)
        store.optimize_inferred_companion.assert_not_called()

    def test_refreshes_the_cache_for_the_inferred_triples_only(self):
        store = MagicMock()
        store.insert_triples.return_value = 1
        store.supports_adjacency = True
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        svc.materialize_inferred(result)
        store.refresh_adjacency_for.assert_called_once_with(
            store.insert_triples.call_args[0][0],
            [{"subject": "http://ex.org/a", "predicate": "http://ex.org/p", "object": "http://ex.org/b"}],
        )
        store.rebuild_adjacency.assert_not_called()

    def test_optimizes_before_cache_refresh(self):
        store = MagicMock()
        store.insert_triples.return_value = OVERRIDES_OPTIMIZE_MIN_TRIPLES
        store.supports_adjacency = True
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        svc.materialize_inferred(result)

        method_names = [call[0] for call in store.method_calls]
        optimize_index = method_names.index("optimize_inferred_companion")
        refresh_index = method_names.index("refresh_adjacency_for")
        assert optimize_index < refresh_index

    def test_skips_adjacency_rebuild_when_insert_is_empty(self):
        store = MagicMock()
        store.insert_triples.return_value = 0
        store.supports_adjacency = True
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        svc.materialize_inferred(result)
        store.rebuild_adjacency.assert_not_called()
        store.refresh_adjacency_for.assert_not_called()

    def test_skips_adjacency_rebuild_when_store_does_not_support_it(self):
        store = MagicMock()
        store.insert_triples.return_value = 1
        store.supports_adjacency = False
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        svc.materialize_inferred(result)
        store.rebuild_adjacency.assert_not_called()

    def test_surfaces_adjacency_rebuild_failure(self):
        store = MagicMock()
        store.insert_triples.return_value = 1
        store.supports_adjacency = True
        store.refresh_adjacency_for.side_effect = RuntimeError("adjacency rebuild failed")
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        with pytest.raises(RuntimeError, match="adjacency rebuild failed"):
            svc.materialize_inferred(result)

    def test_skips_optimize_when_store_has_no_companion_hook(self):
        store = MagicMock(spec=["insert_triples"])
        store.insert_triples.return_value = 1
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple(
                    "http://ex.org/a", "http://ex.org/p", "http://ex.org/b", "test"
                ),
            ]
        )
        svc.materialize_inferred(result)
        assert not hasattr(store, "optimize_inferred_companion") or (
            not getattr(store, "optimize_inferred_companion", MagicMock()).called
        )

    def test_skips_batch_subjects(self):
        store = MagicMock()
        store.insert_triples.return_value = 1
        svc = ReasoningService(_domain_session(), triplestore_backend=store)
        result = ReasoningResult(
            inferred_triples=[
                InferredTriple("(batch)", "p", "o", "test"),
                InferredTriple("http://ex.org/a", "p", "o", "test"),
            ]
        )
        svc.materialize_inferred(result)
        triples_arg = store.insert_triples.call_args[0][1]
        assert len(triples_arg) == 1
        assert triples_arg[0]["subject"] == "http://ex.org/a"
